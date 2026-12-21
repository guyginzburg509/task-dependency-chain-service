"""Repository branches that are hard to trigger against a real server:
the insert race and a failure inside a concurrent batch. The query
behaviour itself is tested against real MongoDB in tests/integration."""

from types import SimpleNamespace

import pytest
from bson.errors import InvalidDocument
from pymongo.errors import AutoReconnect, DuplicateKeyError, WriteError

from app.models import TaskEvent
from app.repository import TaskRepository, WriteResult


class ScriptedCollection:
    """update_one returns or raises the scripted outcomes, in order."""

    name = "tasks"

    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.calls = []

    async def update_one(self, query, update, upsert):
        self.calls.append(query)
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def updated(modified=0, upserted_id=None):
    return SimpleNamespace(modified_count=modified, upserted_id=upserted_id)


def event(task_id="A", **kwargs):
    return TaskEvent(id=task_id, title="t", **kwargs)


async def test_insert_race_is_resolved_by_retrying_once():
    collection = ScriptedCollection([DuplicateKeyError("race"), updated(modified=0)])
    assert await TaskRepository(collection).apply_event(event()) is WriteResult.DUPLICATE
    assert len(collection.calls) == 2


async def test_versioned_event_rejected_twice_is_stale():
    collection = ScriptedCollection([DuplicateKeyError("newer"), DuplicateKeyError("newer")])
    result = await TaskRepository(collection).apply_event(event(version=1))
    assert result is WriteResult.STALE
    assert collection.calls[0]["$or"] == [{"version": {"$lte": 1}}, {"version": None}]


async def test_batch_waits_for_all_writes_then_raises_the_failure():
    collection = ScriptedCollection([updated(upserted_id="x"), AutoReconnect("down")])
    repository = TaskRepository(collection, write_concurrency=1)
    with pytest.raises(AutoReconnect):
        await repository.apply_events([event("A"), event("B")])
    assert collection.outcomes == []  # both writes ran


@pytest.mark.parametrize(
    "error",
    [
        WriteError("Document failed validation", code=121),
        InvalidDocument("cannot encode"),
        OverflowError("MongoDB can only handle up to 8-byte ints"),
    ],
)
async def test_an_event_the_store_cannot_accept_is_rejected_not_raised(error, caplog):
    collection = ScriptedCollection([error])
    assert await TaskRepository(collection).apply_event(event()) is WriteResult.REJECTED
    assert "event rejected by the task store" in caplog.text


async def test_a_transient_write_error_is_raised_for_retry():
    error = WriteError("not primary", code=10107, details={"errorLabels": ["RetryableWriteError"]})
    with pytest.raises(WriteError):
        await TaskRepository(ScriptedCollection([error])).apply_event(event())
