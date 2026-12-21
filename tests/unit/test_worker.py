import asyncio
import logging
import signal
from collections import namedtuple

from aiokafka.errors import CommitFailedError

import app.consumer.__main__ as entrypoint
from app.config import Settings
from app.consumer.processor import BatchStats
from app.consumer.worker import KafkaDeadLetters, LoggingRebalanceListener, Worker, run_worker

TP = namedtuple("TP", "topic partition")
Rec = namedtuple("Rec", "topic partition offset key value")


class FakeConsumer:
    """Serves the scripted polls, then sets the stop event."""

    def __init__(self, polls, stop, commit_error=None):
        self.polls = list(polls)
        self.stop = stop
        self.commit_error = commit_error
        self.commits = 0

    async def getmany(self, timeout_ms, max_records):
        if not self.polls:
            self.stop.set()
            return {}
        return self.polls.pop(0)

    async def commit(self):
        self.commits += 1
        if self.commit_error:
            raise self.commit_error


class CountingProcessor:
    def __init__(self):
        self.batches = []

    async def process(self, records):
        self.batches.append(records)
        return BatchStats(applied=len(records))


def records(partition, *offsets):
    return [Rec("tasks.events", partition, o, None, b"{}") for o in offsets]


async def test_worker_processes_each_partition_then_commits(caplog):
    caplog.set_level(logging.INFO)
    stop = asyncio.Event()
    polls = [
        {TP("t", 0): records(0, 5, 6), TP("t", 1): records(1, 9)},
        {},
        {TP("t", 0): records(0, 7)},
    ]
    consumer, processor = FakeConsumer(polls, stop), CountingProcessor()

    await Worker(consumer, processor, stop, max_records=10).run()

    assert [len(b) for b in processor.batches] == [2, 1, 1]
    assert consumer.commits == 2  # once per non-empty poll
    batch_logs = [r for r in caplog.records if r.getMessage() == "batch processed"]
    assert (batch_logs[0].first_offset, batch_logs[0].last_offset, batch_logs[0].applied) == (
        5,
        6,
        2,
    )


async def test_failed_commit_after_rebalance_is_logged_not_raised(caplog):
    stop = asyncio.Event()
    consumer = FakeConsumer([{TP("t", 0): records(0, 1)}], stop, CommitFailedError("rebalanced"))
    await Worker(consumer, CountingProcessor(), stop, max_records=10).run()
    assert "offset commit failed, records will be redelivered" in caplog.text


async def test_dead_letters_keep_the_payload_and_record_the_origin():
    sent = []

    class Producer:
        async def send_and_wait(self, topic, value, key, headers):
            sent.append((topic, value, key, dict(headers)))

    record = Rec("tasks.events", 2, 41, b"k", b"not json")
    await KafkaDeadLetters(Producer(), "dlq").send(record, "event: Invalid JSON")
    topic, value, key, headers = sent[0]
    assert (topic, value, key) == ("dlq", b"not json", b"k")
    assert headers == {
        "error": b"event: Invalid JSON",
        "source_topic": b"tasks.events",
        "source_partition": b"2",
        "source_offset": b"41",
    }


async def test_rebalance_listener_logs_partitions(caplog):
    caplog.set_level(logging.INFO)
    listener = LoggingRebalanceListener()
    await listener.on_partitions_assigned({TP("t", 1), TP("t", 0)})
    await listener.on_partitions_revoked({TP("t", 0)})
    messages = {r.getMessage(): r.partitions for r in caplog.records}
    assert messages == {"partitions assigned": ["t-0", "t-1"], "partitions revoked": ["t-0"]}


async def test_run_worker_stops_cleanly_when_shut_down_while_the_store_is_down(caplog):
    """MongoDB unreachable at startup: the worker waits to retry; a shutdown
    during the wait exits cleanly without ever starting Kafka."""
    caplog.set_level(logging.INFO)
    settings = Settings(
        mongodb_url="mongodb://127.0.0.1:1",
        mongodb_timeout_ms=100,
        redis_url="redis://127.0.0.1:1",
        kafka_bootstrap_servers="127.0.0.1:1",
        consumer_retry_base_seconds=30,
    )
    stop = asyncio.Event()
    task = asyncio.create_task(run_worker(settings, stop))
    for _ in range(100):  # wait until the worker is in its retry wait
        if "task store unavailable, retrying" in caplog.text:
            break
        await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(task, timeout=5)
    assert "shutdown requested while waiting to retry" in caplog.text
    assert "consumer stopped" in caplog.text


def test_entrypoint_installs_signal_handlers_that_stop_the_worker(monkeypatch):
    handlers = {}
    seen = {}

    async def fake_run_worker(settings, stop_event):
        handlers[signal.SIGTERM](signal.SIGTERM, None)
        await asyncio.wait_for(stop_event.wait(), timeout=2)
        seen["settings"] = settings

    monkeypatch.setattr(
        entrypoint.signal, "signal", lambda signum, h: handlers.__setitem__(signum, h)
    )
    monkeypatch.setattr(entrypoint, "run_worker", fake_run_worker)
    monkeypatch.setattr(entrypoint, "configure_logging", lambda level: None)

    settings = Settings()
    entrypoint.main(settings)

    assert set(handlers) == {signal.SIGINT, signal.SIGTERM}
    assert seen["settings"] is settings
