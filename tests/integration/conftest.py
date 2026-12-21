"""Real MongoDB, Redis and Kafka in throwaway containers (testcontainers).

Containers start once per test session. Each test gets its own database,
topics and consumer group, so tests never see each other's data.
"""

import asyncio
import socket
import time
import uuid

import pytest
import redis.asyncio as aioredis
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import MongoClient
from testcontainers.community.mongodb import MongoDbContainer
from testcontainers.community.redis import RedisContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from app.config import Settings

KAFKA_IMAGE = "apache/kafka:3.7.2"
TEST_PARTITIONS = 3


def pytest_collection_modifyitems(items):
    for item in items:
        if "tests/integration" in item.nodeid.replace("\\", "/"):
            item.add_marker(pytest.mark.integration)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


MONGO_INIT_DONE = "MongoDB init process complete; ready for start up."


def _wait_for_mongo(container, url, timeout=60.0):
    """With credentials set, the mongo image runs a temporary mongod to create
    the user, stops it, then starts the real one. Wait for the real one, or the
    first test may connect during the restart."""
    deadline = time.monotonic() + timeout
    while MONGO_INIT_DONE not in "".join(
        part.decode(errors="replace") for part in container.get_logs()
    ):
        if time.monotonic() > deadline:
            raise TimeoutError("mongo init did not complete")
        time.sleep(0.2)
    with MongoClient(url, serverSelectionTimeoutMS=int(timeout * 1000)) as client:
        client.admin.command("ping")


@pytest.fixture(scope="session")
def mongo_url():
    with MongoDbContainer("mongo:7") as container:
        url = container.get_connection_url()
        _wait_for_mongo(container, url)
        yield url


@pytest.fixture(scope="session")
def redis_url():
    with RedisContainer("redis:7-alpine") as container:
        host = container.get_container_host_ip()
        yield f"redis://{host}:{container.get_exposed_port(6379)}/0"


@pytest.fixture(scope="session")
def kafka_bootstrap():
    port = _free_port()
    container = (
        DockerContainer(KAFKA_IMAGE)
        .with_bind_ports(9092, port)
        .with_env("KAFKA_NODE_ID", "1")
        .with_env("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env("KAFKA_LISTENERS", "EXTERNAL://:9092,BROKER://:19092,CONTROLLER://:9093")
        .with_env(
            "KAFKA_ADVERTISED_LISTENERS", f"EXTERNAL://localhost:{port},BROKER://localhost:19092"
        )
        .with_env(
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
            "CONTROLLER:PLAINTEXT,BROKER:PLAINTEXT,EXTERNAL:PLAINTEXT",
        )
        .with_env("KAFKA_INTER_BROKER_LISTENER_NAME", "BROKER")
        .with_env("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .with_env("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
        .with_env("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .with_env("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .with_env("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .waiting_for(LogMessageWaitStrategy("Kafka Server started"))
    )
    with container:
        yield f"localhost:{port}"


@pytest.fixture
def suffix() -> str:
    return uuid.uuid4().hex[:10]


@pytest.fixture
def base_settings(mongo_url, redis_url, suffix) -> Settings:
    """Settings for MongoDB and Redis only (no Kafka needed)."""
    return Settings(
        mongodb_url=mongo_url,
        mongodb_db=f"test_{suffix}",
        redis_url=redis_url,
        redis_timeout_seconds=1.0,
        cache_ttl_seconds=60,
    )


@pytest.fixture
async def kafka_settings(base_settings, kafka_bootstrap, suffix) -> Settings:
    settings = base_settings.model_copy(
        update={
            "kafka_bootstrap_servers": kafka_bootstrap,
            "kafka_topic": f"events-{suffix}",
            "kafka_dlq_topic": f"dlq-{suffix}",
            "kafka_group_id": f"group-{suffix}",
            "consumer_retry_base_seconds": 0.05,
        }
    )
    admin = AIOKafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    await admin.start()
    try:
        await admin.create_topics(
            [
                NewTopic(settings.kafka_topic, TEST_PARTITIONS, 1),
                NewTopic(settings.kafka_dlq_topic, 1, 1),
            ]
        )
    finally:
        await admin.close()
    return settings


@pytest.fixture
async def mongo_db(base_settings):
    client = AsyncIOMotorClient(base_settings.mongodb_url)
    try:
        yield client[base_settings.mongodb_db]
    finally:
        await client.drop_database(base_settings.mongodb_db)
        client.close()


@pytest.fixture
async def redis_client(base_settings):
    client = aioredis.from_url(base_settings.redis_url, decode_responses=True)
    await client.flushdb()
    try:
        yield client
    finally:
        await client.aclose()


async def eventually(check, within=20.0, interval=0.1):
    """Await ``check()`` until it returns a truthy value, or fail after ``within`` seconds."""
    deadline = time.monotonic() + within
    while True:
        result = await check()
        if result:
            return result
        if time.monotonic() > deadline:
            raise AssertionError(f"condition not met within {within}s")
        await asyncio.sleep(interval)
