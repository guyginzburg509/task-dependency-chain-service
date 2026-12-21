"""The real app (lifespan, MongoDB, Redis), including degraded modes."""

import logging

import pytest
import redis
from fastapi.testclient import TestClient
from pymongo import MongoClient

from app.cache import chain_key
from app.main import create_app
from app.models import ChainStatus, DependencyChain
from app.repository import TASK_ID_INDEX

UNREACHABLE_MONGO = "mongodb://127.0.0.1:1"
UNREACHABLE_REDIS = "redis://127.0.0.1:1"


@pytest.fixture
def tasks(base_settings):
    client = MongoClient(base_settings.mongodb_url)
    yield client[base_settings.mongodb_db]["tasks"]
    client.drop_database(base_settings.mongodb_db)
    client.close()


@pytest.fixture
def cache_store(base_settings):
    client = redis.from_url(base_settings.redis_url, decode_responses=True)
    client.flushdb()
    yield client
    client.close()


def seed(tasks, *edges):
    tasks.insert_many([{"id": i, "title": f"title {i}", "parent_task_id": p} for i, p in edges])


def test_startup_creates_the_unique_index(base_settings, tasks):
    with TestClient(create_app(base_settings)):
        assert TASK_ID_INDEX in tasks.index_information()


def test_complete_chain_is_served_and_cached(base_settings, tasks, cache_store):
    seed(tasks, ("A", None), ("B", "A"), ("C", "B"))
    with TestClient(create_app(base_settings)) as client:
        body = client.get("/tasks/C/dependencies").json()
        assert body["status"] == "complete"
        assert [t["id"] for t in body["dependencies"]] == ["B", "A"]
        assert cache_store.exists(chain_key("C"))
        assert cache_store.smembers("members:A") == {"C"}
        assert client.get("/tasks/C/dependencies").json() == body  # served from cache


def test_incomplete_chain_is_not_cached_and_heals_when_the_task_arrives(
    base_settings, tasks, cache_store
):
    seed(tasks, ("F", "D"))
    with TestClient(create_app(base_settings)) as client:
        first = client.get("/tasks/F/dependencies").json()
        assert (first["status"], first["missing_task_id"]) == ("incomplete", "D")
        assert not cache_store.exists(chain_key("F"))

        seed(tasks, ("D", None))
        second = client.get("/tasks/F/dependencies").json()
        assert second["status"] == "complete" and second["dependencies"][0]["id"] == "D"


def test_existing_endpoint_and_not_found(base_settings, tasks):
    seed(tasks, ("A", None))
    with TestClient(create_app(base_settings)) as client:
        assert client.get("/tasks/A").json() == {
            "id": "A",
            "title": "title A",
            "parent_task_id": None,
        }
        assert client.get("/tasks/nope/dependencies").status_code == 404


def test_redis_down_still_serves_chains_from_mongo(base_settings, tasks):
    seed(tasks, ("A", None), ("B", "A"))
    settings = base_settings.model_copy(
        update={"redis_url": UNREACHABLE_REDIS, "redis_timeout_seconds": 0.05}
    )
    with TestClient(create_app(settings)) as client:
        for _ in range(5):  # also exercises the circuit opening
            response = client.get("/tasks/B/dependencies")
            assert response.status_code == 200
            assert response.json()["status"] == "complete"


def test_mongo_down_serves_cached_chains_and_503_otherwise(base_settings, cache_store, caplog):
    caplog.set_level(logging.WARNING)
    cached = DependencyChain(task_id="B", status=ChainStatus.COMPLETE, dependencies=[])
    cache_store.set(chain_key("B"), cached.model_dump_json())
    settings = base_settings.model_copy(
        update={"mongodb_url": UNREACHABLE_MONGO, "mongodb_timeout_ms": 200}
    )
    with TestClient(create_app(settings)) as client:
        assert client.get("/tasks/B/dependencies").json() == cached.model_dump(mode="json")
        miss = client.get("/tasks/C/dependencies")
        assert miss.status_code == 503 and miss.headers["Retry-After"] == "5"
    assert "could not ensure indexes at startup" in caplog.text
