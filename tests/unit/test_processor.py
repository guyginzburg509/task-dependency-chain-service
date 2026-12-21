import asyncio
import json
from dataclasses import dataclass

import pytest
from pydantic import ValidationError
from pymongo.errors import AutoReconnect, ExecutionTimeout, OperationFailure

from app.consumer.processor import (
    BatchStats,
    EventProcessor,
    Retry,
    ShutdownRequested,
    describe,
)
from app.db import is_transient
from app.models import TaskEvent
from app.repository import WriteResult
from tests.fakes import FakeCache


@dataclass
class Rec:
    value: bytes | None
    offset: int = 0
    partition: int = 0
    topic: str = "tasks.events"
    key: bytes | None = None


def rec(offset=0, key=None, **event):
    return Rec(value=json.dumps(event).encode(), offset=offset, key=key)


class ScriptedRepository:
    """Returns the scripted results; can fail a number of times first."""

    def __init__(self, results=None, failures=()):
        self.results = results
        self.failures = list(failures)
        self.batches: list[list[TaskEvent]] = []

    async def apply_events(self, events):
        self.batches.append(list(events))
        if self.failures:
            raise self.failures.pop(0)
        return self.results or [WriteResult.APPLIED] * len(events)


class RecordingDeadLetters:
    def __init__(self):
        self.sent = []

    async def send(self, record, reason):
        self.sent.append((record, reason))


def no_jitter():
    return 0.0


def make_processor(repo, cache=None, dlq=None, stop=None):
    retry = Retry(0.001, 0.002, stop or asyncio.Event(), jitter=no_jitter)
    return EventProcessor(repo, cache or FakeCache(), dlq or RecordingDeadLetters(), retry)


# ---------- EventProcessor ----------


async def test_counts_results_and_invalidates_only_changed_tasks():
    repo = ScriptedRepository(
        results=[WriteResult.APPLIED, WriteResult.DUPLICATE, WriteResult.STALE, WriteResult.APPLIED]
    )
    cache = FakeCache()
    records = [
        rec(0, id="A", title="a"),
        rec(1, id="B", title="b"),
        rec(2, id="C", title="c", version=1),
        rec(3, id="A", title="a2"),
    ]
    stats = await make_processor(repo, cache).process(records)
    assert stats == BatchStats(applied=2, duplicate=1, stale=1, invalid=0)
    assert [e.id for e in repo.batches[0]] == ["A", "B", "C", "A"]
    assert cache.invalidated == [{"A"}]


async def test_invalid_records_go_to_the_dead_letter_sink(caplog):
    dlq = RecordingDeadLetters()
    repo = ScriptedRepository()
    bad = [Rec(value=b"not json", offset=1), Rec(value=None, offset=2), rec(3, title="no id")]
    stats = await make_processor(repo, dlq=dlq).process([rec(0, id="A", title="a"), *bad])
    assert stats.invalid == 3 and stats.applied == 1
    assert [r.offset for r, _ in dlq.sent] == [1, 2, 3]
    assert dlq.sent[2][1] == "id: Field required"
    assert "invalid event sent to dead-letter topic" in caplog.text


async def test_batch_with_only_invalid_records_does_not_touch_the_store():
    repo, cache = ScriptedRepository(), FakeCache()
    stats = await make_processor(repo, cache).process([Rec(value=b"{}")])
    assert stats.invalid == 1 and repo.batches == [] and cache.invalidated == []


async def test_transient_store_errors_are_retried_until_they_succeed(caplog):
    repo = ScriptedRepository(failures=[AutoReconnect("down"), AutoReconnect("still down")])
    stats = await make_processor(repo).process([rec(0, id="A", title="a")])
    assert stats.applied == 1 and len(repo.batches) == 3
    assert caplog.text.count("task store unavailable, retrying") == 2


# ---------- Retry ----------


async def test_non_transient_errors_are_raised_immediately():
    failure = OperationFailure("bad", code=2)
    retry = Retry(0.001, 0.002, asyncio.Event(), jitter=no_jitter)

    async def operation():
        raise failure

    with pytest.raises(OperationFailure):
        await retry.run(operation)


async def test_shutdown_interrupts_the_wait_between_retries():
    stop = asyncio.Event()
    retry = Retry(10, 10, stop, jitter=no_jitter)

    async def operation():
        stop.set()
        raise AutoReconnect("down")

    with pytest.raises(ShutdownRequested):
        await asyncio.wait_for(retry.run(operation), timeout=2)


async def test_backoff_doubles_and_is_capped():
    stop = asyncio.Event()
    delays = []
    retry = Retry(1, 3, stop, jitter=lambda: 1.0)

    async def fake_wait(delay):
        delays.append(delay)

    retry._wait = fake_wait
    calls = iter([AutoReconnect()] * 4 + [None])

    async def operation():
        error = next(calls)
        if error:
            raise error
        return "done"

    assert await retry.run(operation) == "done"
    assert delays == [1, 2, 3, 3]


def test_transient_classification():
    assert is_transient(AutoReconnect("x"))
    assert is_transient(OperationFailure("x", details={"errorLabels": ["RetryableWriteError"]}))
    assert is_transient(ExecutionTimeout("x"))
    assert not is_transient(OperationFailure("x", code=2))


def test_describe_omits_input_values():
    with pytest.raises(ValidationError) as info:
        TaskEvent.model_validate_json(json.dumps({"id": "bad id", "title": "secret"}))
    reason = describe(info.value)
    assert reason.startswith("id: ") and "secret" not in reason and "bad id" not in reason


async def test_events_the_store_rejects_go_to_the_dead_letter_sink():
    dlq = RecordingDeadLetters()
    repo = ScriptedRepository(results=[WriteResult.REJECTED, WriteResult.APPLIED])
    cache = FakeCache()
    records = [rec(0, id="A", title="a"), rec(1, id="B", title="b")]
    stats = await make_processor(repo, cache, dlq).process(records)
    assert (stats.rejected, stats.applied) == (1, 1)
    assert [(r.offset, reason) for r, reason in dlq.sent] == [(0, "rejected by the task store")]
    assert cache.invalidated == [{"B"}]


async def test_message_key_that_differs_from_the_task_id_is_logged_and_processed(caplog):
    repo = ScriptedRepository()
    records = [rec(0, key=b"other", id="A", title="a"), rec(1, key=b"B", id="B", title="b")]
    stats = await make_processor(repo).process(records)
    assert stats.applied == 2
    warnings = [r for r in caplog.records if r.getMessage() == "message key does not match task id"]
    assert [w.task_id for w in warnings] == ["A"]
