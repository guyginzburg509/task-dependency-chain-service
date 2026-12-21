"""Put test task events on the Kafka topic.

    python -m scripts.produce_events chain --depth 5
    python -m scripts.produce_events out-of-order --depth 5
    python -m scripts.produce_events replay --depth 3
    python -m scripts.produce_events stale
    python -m scripts.produce_events cycle
    python -m scripts.produce_events invalid
    python -m scripts.produce_events random --count 1000

Every run uses a fresh id prefix (or --prefix), so runs never collide. Each
message is keyed by the task id, like upstream, which keeps the events for one
task in order on one partition.
"""

import argparse
import asyncio
import json
import random
import uuid
from collections.abc import Sequence
from typing import Any

from aiokafka import AIOKafkaProducer

from app.config import settings

Message = tuple[str, bytes]  # (key, value)

MAX_LINKS = 10

SCENARIOS = ("chain", "out-of-order", "replay", "stale", "cycle", "invalid", "random")


def task(task_id: str, title: str, parent: str | None, version: int | None = None) -> dict:
    event: dict[str, Any] = {"id": task_id, "title": title, "parent_task_id": parent}
    if version is not None:
        event["version"] = version
    return event


def chain(prefix: str, depth: int) -> list[dict]:
    """A linear chain of ``depth`` tasks: ``{prefix}-0`` is the root, the last one the leaf."""
    return [
        task(f"{prefix}-{i}", f"Task {i}", f"{prefix}-{i - 1}" if i else None) for i in range(depth)
    ]


def random_forest(prefix: str, count: int, rng: random.Random) -> list[dict]:
    """``count`` tasks in random trees, shuffled, with about 10% sent twice."""
    events = []
    for i in range(count):
        parent = f"{prefix}-{rng.randrange(i)}" if i and rng.random() < 0.9 else None
        events.append(task(f"{prefix}-{i}", f"Task {i}", parent))
    events += rng.sample(events, count // 10)
    rng.shuffle(events)
    return events


def build_messages(
    scenario: str, prefix: str, depth: int = 5, count: int = 100, seed: int | None = None
) -> list[Message]:
    if scenario == "chain":
        events = chain(prefix, depth)
    elif scenario == "out-of-order":
        events = list(reversed(chain(prefix, depth)))
    elif scenario == "replay":
        events = chain(prefix, depth) * 2
    elif scenario == "stale":
        events = [
            task(f"{prefix}-0", "Version 2 (newest)", None, version=2),
            task(f"{prefix}-0", "Version 1 (stale)", None, version=1),
        ]
    elif scenario == "cycle":
        a, b, c = f"{prefix}-a", f"{prefix}-b", f"{prefix}-c"
        events = [task(a, "A", b), task(b, "B", a), task(c, "C", a)]
    elif scenario == "invalid":
        return [
            (f"{prefix}-bad-1", b"not json"),
            (f"{prefix}-bad-2", json.dumps({"title": "no id"}).encode()),
            (f"{prefix}-bad-3", json.dumps({"id": {"$ne": None}, "title": "injection"}).encode()),
        ]
    elif scenario == "random":
        events = random_forest(prefix, count, random.Random(seed))
    else:
        raise ValueError(f"unknown scenario: {scenario}")
    return [(e["id"], json.dumps(e).encode()) for e in events]


async def publish(messages: Sequence[Message], bootstrap_servers: str, topic: str) -> None:
    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers, acks="all", enable_idempotence=True
    )
    await producer.start()
    try:
        sends = [
            await producer.send(topic, value=value, key=key.encode()) for key, value in messages
        ]
        await asyncio.gather(*sends)
    finally:
        await producer.stop()


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Produce test task events.")
    parser.add_argument("scenario", choices=SCENARIOS)
    parser.add_argument("--depth", type=int, default=5, help="chain length")
    parser.add_argument("--count", type=int, default=100, help="tasks for 'random'")
    parser.add_argument("--prefix", default=None, help="task id prefix (default: random)")
    parser.add_argument("--seed", type=int, default=None, help="seed for 'random'")
    parser.add_argument("--bootstrap-servers", default=settings.kafka_bootstrap_servers)
    parser.add_argument("--topic", default=settings.kafka_topic)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> list[Message]:
    args = parse_args(argv)
    prefix = args.prefix or uuid.uuid4().hex[:8]
    messages = build_messages(args.scenario, prefix, args.depth, args.count, args.seed)
    asyncio.run(publish(messages, args.bootstrap_servers, args.topic))
    print(f"Published {len(messages)} '{args.scenario}' events to {args.topic}.")
    keys = list(dict.fromkeys(key for key, _ in messages))
    for key in keys[:MAX_LINKS]:
        print(f"  http://localhost:8000/tasks/{key}/dependencies")
    if len(keys) > MAX_LINKS:
        print(f"  ... and {len(keys) - MAX_LINKS} more")
    return messages


if __name__ == "__main__":
    main()
