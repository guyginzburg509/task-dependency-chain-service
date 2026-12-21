"""The Kafka side of ingestion: poll, process, commit."""

import asyncio
import logging
import time

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
from aiokafka.errors import CommitFailedError

from app.cache import ChainCache, CircuitBreaker
from app.config import Settings
from app.consumer.processor import EventProcessor, Record, Retry, ShutdownRequested
from app.db import create_mongo_client, create_redis_client, tasks_collection
from app.repository import TaskRepository

logger = logging.getLogger(__name__)

POLL_TIMEOUT_MS = 1000
MAX_REASON_BYTES = 1000


class KafkaDeadLetters:
    """Copies an invalid record to the dead-letter topic, with the reason and
    its origin in headers, so it can be inspected and replayed."""

    def __init__(self, producer: AIOKafkaProducer, topic: str):
        self._producer = producer
        self._topic = topic

    async def send(self, record: Record, reason: str) -> None:
        headers = [
            ("error", reason.encode()[:MAX_REASON_BYTES]),
            ("source_topic", record.topic.encode()),
            ("source_partition", str(record.partition).encode()),
            ("source_offset", str(record.offset).encode()),
        ]
        await self._producer.send_and_wait(
            self._topic, value=record.value, key=record.key, headers=headers
        )


class LoggingRebalanceListener(ConsumerRebalanceListener):
    async def on_partitions_revoked(self, revoked):
        logger.info("partitions revoked", extra={"partitions": _names(revoked)})

    async def on_partitions_assigned(self, assigned):
        logger.info("partitions assigned", extra={"partitions": _names(assigned)})


def _names(partitions) -> list[str]:
    return sorted(f"{tp.topic}-{tp.partition}" for tp in partitions)


class Worker:
    """Commits offsets only after every fetched batch is stored (at-least-once).
    Redelivery is safe because the writes are idempotent."""

    def __init__(
        self,
        consumer: AIOKafkaConsumer,
        processor: EventProcessor,
        stop_event: asyncio.Event,
        max_records: int,
    ):
        self._consumer = consumer
        self._processor = processor
        self._stop = stop_event
        self._max_records = max_records

    async def run(self) -> None:
        while not self._stop.is_set():
            batches = await self._consumer.getmany(
                timeout_ms=POLL_TIMEOUT_MS, max_records=self._max_records
            )
            if not batches:
                continue
            for partition, records in batches.items():
                start = time.perf_counter()
                stats = await self._processor.process(records)
                logger.info(
                    "batch processed",
                    extra={
                        "partition": partition.partition,
                        "first_offset": records[0].offset,
                        "last_offset": records[-1].offset,
                        "applied": stats.applied,
                        "duplicate": stats.duplicate,
                        "stale": stats.stale,
                        "invalid": stats.invalid,
                        "rejected": stats.rejected,
                        "duration_ms": round((time.perf_counter() - start) * 1000, 2),
                    },
                )
            await self._commit()

    async def _commit(self) -> None:
        try:
            await self._consumer.commit()
        except CommitFailedError as error:
            # The group rebalanced while we were processing. The records will be
            # delivered again and re-applied idempotently.
            logger.warning(
                "offset commit failed, records will be redelivered", extra={"error": repr(error)}
            )


async def run_worker(settings: Settings, stop_event: asyncio.Event) -> None:
    mongo = create_mongo_client(settings)
    redis_client = create_redis_client(settings)
    repository = TaskRepository(
        tasks_collection(mongo, settings), query_timeout_ms=settings.mongodb_query_timeout_ms
    )
    retry = Retry(
        settings.consumer_retry_base_seconds, settings.consumer_retry_max_seconds, stop_event
    )
    breaker = CircuitBreaker(settings.circuit_failure_threshold, settings.circuit_reset_seconds)
    cache = ChainCache(redis_client, settings.cache_ttl_seconds, breaker)
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers, acks="all", enable_idempotence=True
    )
    consumer = AIOKafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    try:
        await retry.run(repository.ensure_indexes)
        await producer.start()
        consumer.subscribe([settings.kafka_topic], listener=LoggingRebalanceListener())
        await consumer.start()
        logger.info(
            "consumer started",
            extra={"group": settings.kafka_group_id, "topic": settings.kafka_topic},
        )
        processor = EventProcessor(
            repository, cache, KafkaDeadLetters(producer, settings.kafka_dlq_topic), retry
        )
        await Worker(consumer, processor, stop_event, settings.consumer_max_records).run()
    except ShutdownRequested:
        logger.info("shutdown requested while waiting to retry")
    finally:
        await consumer.stop()
        await producer.stop()
        mongo.close()
        await redis_client.aclose()
        logger.info("consumer stopped")
