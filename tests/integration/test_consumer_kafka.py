"""The consumer worker against real Kafka, MongoDB and Redis."""

import asyncio
import json

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition

from app.cache import ChainCache, CircuitBreaker, chain_key
from app.consumer.worker import run_worker
from app.models import ChainStatus, DependencyChain, Task
from scripts.produce_events import build_messages, publish
from tests.integration.conftest import TEST_PARTITIONS, eventually


@pytest.fixture
async def worker(kafka_settings):
    stop = asyncio.Event()
    task = asyncio.create_task(run_worker(kafka_settings, stop))
    yield kafka_settings
    stop.set()
    await asyncio.wait_for(task, timeout=15)


async def send(settings, messages):
    await publish(messages, settings.kafka_bootstrap_servers, settings.kafka_topic)


async def count(mongo_db, **query):
    return await mongo_db["tasks"].count_documents(query)


async def test_out_of_order_and_replayed_events_end_in_the_right_state(worker, mongo_db):
    messages = build_messages("out-of-order", "t", depth=4) + build_messages("replay", "t", depth=4)
    await send(worker, messages)

    async def leaf_complete():
        return await mongo_db["tasks"].find_one({"id": "t-3"}) and await count(mongo_db) == 4

    await eventually(leaf_complete)
    docs = {d["id"]: d for d in await mongo_db["tasks"].find({}, {"_id": 0}).to_list(None)}
    assert docs == {
        f"t-{i}": {
            "id": f"t-{i}",
            "title": f"Task {i}",
            "parent_task_id": f"t-{i - 1}" if i else None,
        }
        for i in range(4)
    }


async def test_stale_version_is_ignored(worker, mongo_db):
    await send(worker, build_messages("stale", "s"))

    async def stored_title():
        doc = await mongo_db["tasks"].find_one({"id": "s-0"})
        return doc and doc["title"]

    assert await eventually(stored_title) == "Version 2 (newest)"
    await asyncio.sleep(0.5)  # give the stale event time to be (not) applied
    assert await stored_title() == "Version 2 (newest)"


async def test_invalid_events_go_to_the_dead_letter_topic_with_their_origin(worker):
    await send(worker, build_messages("invalid", "bad"))
    dlq = AIOKafkaConsumer(
        worker.kafka_dlq_topic,
        bootstrap_servers=worker.kafka_bootstrap_servers,
        auto_offset_reset="earliest",
    )
    await dlq.start()
    try:
        received = []

        async def three_received():
            batch = await dlq.getmany(timeout_ms=500)
            received.extend(r for records in batch.values() for r in records)
            return len(received) >= 3

        await eventually(three_received)
    finally:
        await dlq.stop()
    headers = [dict(r.headers) for r in received]
    assert {h["source_topic"] for h in headers} == {worker.kafka_topic.encode()}
    assert all(h["error"] and h["source_offset"].isdigit() for h in headers)
    assert {r.value for r in received} == {value for _, value in build_messages("invalid", "bad")}


async def test_changed_ancestor_invalidates_cached_chains(worker, mongo_db, redis_client):
    await send(worker, build_messages("chain", "c", depth=3))

    async def all_stored():
        return await count(mongo_db) == 3

    await eventually(all_stored)
    cache = ChainCache(redis_client, 60, CircuitBreaker(3, 30))
    root = Task(id="c-0", title="Task 0", parent_task_id=None)
    middle = Task(id="c-1", title="Task 1", parent_task_id="c-0")
    await cache.set(
        DependencyChain(task_id="c-2", status=ChainStatus.COMPLETE, dependencies=[middle, root])
    )

    renamed = {"id": "c-0", "title": "Renamed root", "parent_task_id": None}
    await send(worker, [("c-0", json.dumps(renamed).encode())])

    async def invalidated():
        return not await redis_client.exists(chain_key("c-2"))

    await eventually(invalidated)


async def test_offsets_are_committed_after_processing(worker, mongo_db):
    await send(worker, build_messages("chain", "o", depth=6))

    async def all_stored():
        return await count(mongo_db) == 6

    await eventually(all_stored)
    check = AIOKafkaConsumer(
        bootstrap_servers=worker.kafka_bootstrap_servers, group_id=worker.kafka_group_id
    )
    await check.start()
    try:
        partitions = [TopicPartition(worker.kafka_topic, p) for p in range(TEST_PARTITIONS)]

        async def committed_total():
            offsets = [await check.committed(tp) or 0 for tp in partitions]
            return sum(offsets) == 6

        await eventually(committed_total)
    finally:
        await check.stop()


async def test_an_event_the_store_refuses_does_not_block_the_partition(kafka_settings, mongo_db):
    await mongo_db.create_collection("tasks", validator={"title": {"$ne": "forbidden"}})
    stop = asyncio.Event()
    worker = asyncio.create_task(run_worker(kafka_settings, stop))
    try:
        refused = {"id": "p-0", "title": "forbidden", "parent_task_id": None}
        accepted = {"id": "p-0", "title": "accepted", "parent_task_id": None}
        await send(kafka_settings, [("p-0", json.dumps(e).encode()) for e in (refused, accepted)])

        async def accepted_stored():
            doc = await mongo_db["tasks"].find_one({"id": "p-0"})
            return doc and doc["title"] == "accepted"

        await eventually(accepted_stored)
        assert not worker.done()  # the worker did not crash on the refused event
    finally:
        stop.set()
        await asyncio.wait_for(worker, timeout=15)
