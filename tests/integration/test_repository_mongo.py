import asyncio

import pytest
from pymongo.errors import DuplicateKeyError

from app.chain import build_chain
from app.models import ChainStatus, TaskEvent
from app.repository import TaskRepository, WriteResult


def event(task_id, title="t", parent=None, version=None):
    return TaskEvent(id=task_id, title=title, parent_task_id=parent, version=version)


@pytest.fixture
async def repo(mongo_db):
    repository = TaskRepository(mongo_db["tasks"])
    await repository.ensure_indexes()
    return repository


async def stored(mongo_db, task_id):
    return await mongo_db["tasks"].find_one({"id": task_id}, {"_id": 0})


async def chain_of(repo, task_id, max_depth=100):
    task, ancestors = await repo.get_with_ancestors(task_id, max_depth)
    return build_chain(task, ancestors, max_depth)


# ---------- indexes ----------


async def test_ensure_indexes_is_idempotent_and_enforces_unique_ids(repo, mongo_db):
    await repo.ensure_indexes()
    await mongo_db["tasks"].insert_one({"id": "A", "title": "t"})
    with pytest.raises(DuplicateKeyError):
        await mongo_db["tasks"].insert_one({"id": "A", "title": "again"})


# ---------- idempotent upserts ----------


async def test_insert_then_duplicate_then_change(repo, mongo_db):
    assert await repo.apply_event(event("A", "first")) is WriteResult.APPLIED
    assert await repo.apply_event(event("A", "first")) is WriteResult.DUPLICATE
    assert await repo.apply_event(event("A", "second", parent="P")) is WriteResult.APPLIED
    assert await stored(mongo_db, "A") == {"id": "A", "title": "second", "parent_task_id": "P"}
    assert await mongo_db["tasks"].count_documents({}) == 1


async def test_older_version_never_overwrites_a_newer_one(repo, mongo_db):
    assert await repo.apply_event(event("A", "v2", version=2)) is WriteResult.APPLIED
    assert await repo.apply_event(event("A", "v1", version=1)) is WriteResult.STALE
    assert await repo.apply_event(event("A", "v2", version=2)) is WriteResult.DUPLICATE
    assert await repo.apply_event(event("A", "v3", version=3)) is WriteResult.APPLIED
    doc = await stored(mongo_db, "A")
    assert (doc["title"], doc["version"]) == ("v3", 3)


async def test_versioned_event_applies_over_an_unversioned_task(repo, mongo_db):
    await repo.apply_event(event("A", "plain"))
    assert await repo.apply_event(event("A", "v1", version=1)) is WriteResult.APPLIED
    assert (await stored(mongo_db, "A"))["title"] == "v1"


async def test_batch_applies_events_for_the_same_task_in_order(repo, mongo_db):
    results = await repo.apply_events(
        [event("A", "1"), event("B", "b"), event("A", "2"), event("A", "2")]
    )
    assert results == [
        WriteResult.APPLIED,
        WriteResult.APPLIED,
        WriteResult.APPLIED,
        WriteResult.DUPLICATE,
    ]
    assert (await stored(mongo_db, "A"))["title"] == "2"


async def test_concurrent_writers_of_the_same_new_task_create_one_document(mongo_db, repo):
    other = TaskRepository(mongo_db["tasks"])
    results = await asyncio.gather(*(r.apply_event(event("A", "same")) for r in [repo, other] * 5))
    assert set(results) <= {WriteResult.APPLIED, WriteResult.DUPLICATE}
    assert await mongo_db["tasks"].count_documents({"id": "A"}) == 1


# ---------- reads ----------


async def test_get_hides_the_mongo_id(repo):
    await repo.apply_event(event("A", "t"))
    assert await repo.get("A") == {"id": "A", "title": "t", "parent_task_id": None}
    assert await repo.get("nope") is None


async def test_unknown_task_has_no_chain(repo):
    assert await repo.get_with_ancestors("nope", 10) is None


async def test_chain_in_order_after_out_of_order_arrival(repo):
    for task_id, parent in [("D", "C"), ("C", "B"), ("A", None), ("B", "A")]:
        await repo.apply_event(event(task_id, parent=parent))
    chain = await chain_of(repo, "D")
    assert chain.status is ChainStatus.COMPLETE
    assert [t.id for t in chain.dependencies] == ["C", "B", "A"]


async def test_chain_is_incomplete_until_the_missing_task_arrives(repo):
    await repo.apply_event(event("F", parent="D"))
    first = await chain_of(repo, "F")
    assert (first.status, first.missing_task_id) == (ChainStatus.INCOMPLETE, "D")

    await repo.apply_event(event("D"))
    assert (await chain_of(repo, "F")).status is ChainStatus.COMPLETE


@pytest.mark.parametrize(
    ("edges", "start", "expected"),
    [
        ([("A", "A")], "A", []),
        ([("A", "B"), ("B", "A")], "A", ["B"]),
        ([("X", "A"), ("A", "B"), ("B", "C"), ("C", "A")], "X", ["A", "B", "C"]),
    ],
)
async def test_cycles_terminate_and_are_reported(repo, edges, start, expected):
    for task_id, parent in edges:
        await repo.apply_event(event(task_id, parent=parent))
    chain = await asyncio.wait_for(chain_of(repo, start), timeout=5)
    assert chain.status is ChainStatus.CYCLE_DETECTED
    assert [t.id for t in chain.dependencies] == expected


async def test_max_depth_limits_what_is_fetched(repo):
    for i in range(6):
        await repo.apply_event(event(f"t{i}", parent=f"t{i - 1}" if i else None))
    task, ancestors = await repo.get_with_ancestors("t5", max_depth=3)
    assert task == {"id": "t5", "parent_task_id": "t4"}
    assert sorted(a["id"] for a in ancestors) == ["t2", "t3", "t4"]
    assert (await chain_of(repo, "t5", max_depth=3)).status is ChainStatus.TRUNCATED


# ---------- chunked ancestor fetching ----------


@pytest.mark.parametrize("chunk_depth", [1, 2, 3, 1000])
async def test_chunk_size_never_changes_the_chain(mongo_db, chunk_depth):
    repo = TaskRepository(mongo_db["tasks"], chunk_depth=chunk_depth)
    await repo.ensure_indexes()
    edges = [("t0", None)] + [(f"t{i}", f"t{i - 1}") for i in range(1, 7)]  # a 7-task chain
    edges += [("f", "ghost1"), ("x", "a"), ("a", "b"), ("b", "c"), ("c", "a")]
    for task_id, parent in edges:
        await repo.apply_event(event(task_id, parent=parent))

    complete = await chain_of(repo, "t6")
    assert complete.status is ChainStatus.COMPLETE
    assert [t.id for t in complete.dependencies] == [f"t{i}" for i in range(5, -1, -1)]

    truncated = await chain_of(repo, "t6", max_depth=4)
    assert truncated.status is ChainStatus.TRUNCATED and len(truncated.dependencies) == 4

    missing = await chain_of(repo, "f")
    assert (missing.status, missing.missing_task_id) == (ChainStatus.INCOMPLETE, "ghost1")

    cycle = await chain_of(repo, "x")
    assert cycle.status is ChainStatus.CYCLE_DETECTED
    assert [t.id for t in cycle.dependencies] == ["a", "b", "c"]


async def test_deep_chain_with_long_titles_stays_under_the_16mb_document_limit(repo, mongo_db):
    """9,000 ancestors with 512 four-byte characters each: about 19 MB of
    titles. A single $graphLookup result document would exceed 16 MB."""
    title = "😀" * 512
    depth = 9000
    await mongo_db["tasks"].insert_many(
        [
            {"id": f"d{i}", "title": title, "parent_task_id": f"d{i - 1}" if i else None}
            for i in range(depth)
        ]
    )
    chain = await chain_of(repo, f"d{depth - 1}", max_depth=10_000)
    assert chain.status is ChainStatus.COMPLETE
    assert len(chain.dependencies) == depth - 1


# ---------- events the store refuses ----------


async def test_event_refused_by_a_collection_validator_is_rejected(mongo_db):
    """For example, a validation rule added by an operator. The event is
    rejected; it must not raise, or the consumer would crash on it forever."""
    await mongo_db.create_collection("tasks", validator={"title": {"$ne": "forbidden"}})
    repo = TaskRepository(mongo_db["tasks"])
    await repo.ensure_indexes()
    assert await repo.apply_event(event("A", "forbidden")) is WriteResult.REJECTED
    assert await repo.apply_event(event("A", "fine")) is WriteResult.APPLIED
