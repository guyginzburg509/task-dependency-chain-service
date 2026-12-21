"""Acceptance tests for TDS-142, run against the running docker compose stack:

    docker compose up -d --build --wait
    pytest -m e2e

Events go through the real Kafka topic and the real consumer; results are read
through the real API. One test per acceptance criterion.
"""

import asyncio
import json
import os
import subprocess
import time
import uuid

import httpx
import pytest
from pymongo import MongoClient

from scripts.produce_events import build_messages, publish

pytestmark = pytest.mark.e2e

API = os.getenv("E2E_API_URL", "http://localhost:8000")
KAFKA = os.getenv("E2E_KAFKA", "localhost:9092")
MONGO = os.getenv("E2E_MONGO", "mongodb://localhost:27017")
TOPIC = "tasks.events"


@pytest.fixture(scope="module")
def api():
    with httpx.Client(base_url=API, timeout=10) as client:
        try:
            client.get("/docs")
        except httpx.ConnectError:
            pytest.skip("the docker compose stack is not running")
        yield client


@pytest.fixture
def prefix():
    return f"e2e{uuid.uuid4().hex[:8]}"


def send(messages):
    asyncio.run(publish(messages, KAFKA, TOPIC))


def send_events(*events):
    send([(e["id"], json.dumps(e).encode()) for e in events])


def eventually(check, timeout=30.0):
    deadline = time.monotonic() + timeout
    while True:
        result = check()
        if result:
            return result
        if time.monotonic() > deadline:
            raise AssertionError(f"condition not met within {timeout}s")
        time.sleep(0.2)


def chain_when(api, task_id, status):
    def check():
        response = api.get(f"/tasks/{task_id}/dependencies")
        return (
            response.status_code == 200 and response.json()["status"] == status and response.json()
        )

    return eventually(check)


def test_a_task_from_the_stream_can_be_looked_up(api, prefix):
    send(build_messages("chain", prefix, depth=1))
    response = eventually(lambda: (r := api.get(f"/tasks/{prefix}-0")).status_code == 200 and r)
    assert response.json() == {"id": f"{prefix}-0", "title": "Task 0", "parent_task_id": None}


def test_full_ordered_chain_up_to_the_root(api, prefix):
    send(build_messages("chain", prefix, depth=5))
    body = chain_when(api, f"{prefix}-4", "complete")
    assert [t["id"] for t in body["dependencies"]] == [f"{prefix}-{i}" for i in (3, 2, 1, 0)]


def test_root_returns_an_empty_chain(api, prefix):
    send(build_messages("chain", prefix, depth=1))
    assert chain_when(api, f"{prefix}-0", "complete")["dependencies"] == []


def test_unknown_task_is_not_found(api):
    response = api.get("/tasks/does-not-exist/dependencies")
    assert response.status_code == 404 and response.json() == {"detail": "Task not found"}


def test_chain_is_correct_whatever_the_arrival_order(api, prefix):
    leaf, middle, root = f"{prefix}-2", f"{prefix}-1", f"{prefix}-0"
    send_events({"id": leaf, "title": "Leaf", "parent_task_id": middle})
    waiting = chain_when(api, leaf, "incomplete")
    assert waiting["missing_task_id"] == middle and waiting["dependencies"] == []

    send_events({"id": middle, "title": "Middle", "parent_task_id": root})
    assert chain_when(api, leaf, "incomplete")["missing_task_id"] in (middle, root)

    send_events({"id": root, "title": "Root", "parent_task_id": None})
    body = chain_when(api, leaf, "complete")
    assert [t["id"] for t in body["dependencies"]] == [middle, root]


def test_replayed_events_never_duplicate_or_corrupt_a_task(api, prefix):
    send(build_messages("replay", prefix, depth=3) + build_messages("replay", prefix, depth=3))
    body = chain_when(api, f"{prefix}-2", "complete")
    assert [t["id"] for t in body["dependencies"]] == [f"{prefix}-1", f"{prefix}-0"]
    with MongoClient(MONGO) as client:
        tasks = client["taskdb"]["tasks"]
        for i in range(3):
            assert tasks.count_documents({"id": f"{prefix}-{i}"}) == 1


def test_a_stale_version_never_overwrites_a_newer_one(api, prefix):
    send(build_messages("stale", prefix))
    eventually(lambda: api.get(f"/tasks/{prefix}-0").status_code == 200)
    time.sleep(1)  # let the stale event be processed too
    assert api.get(f"/tasks/{prefix}-0").json()["title"] == "Version 2 (newest)"


def test_a_cycle_in_bad_data_does_not_hang(api, prefix):
    send(build_messages("cycle", prefix))
    body = chain_when(api, f"{prefix}-c", "cycle_detected")
    assert [t["id"] for t in body["dependencies"]] == [f"{prefix}-a", f"{prefix}-b"]


def test_redis_outage_degrades_gracefully(api, prefix):
    send(build_messages("chain", prefix, depth=3))
    chain_when(api, f"{prefix}-2", "complete")
    subprocess.run(["docker", "compose", "stop", "redis"], check=True, capture_output=True)
    try:
        for _ in range(3):
            response = api.get(f"/tasks/{prefix}-2/dependencies")
            assert response.status_code == 200 and response.json()["status"] == "complete"
    finally:
        subprocess.run(["docker", "compose", "start", "redis"], check=True, capture_output=True)


def test_invalid_events_never_block_valid_ones(api, prefix):
    """Invalid events go to the dead-letter topic; valid events behind them on
    the same partition are still ingested."""
    key = f"{prefix}-0"
    bad = [(key, b"not json"), (key, json.dumps({"id": key, "version": -1}).encode())]
    send(bad + build_messages("chain", prefix, depth=1))
    assert chain_when(api, key, "complete")["dependencies"] == []
