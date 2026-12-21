"""Client factories and MongoDB error classification. Clients are created at
startup (API lifespan or worker), never at import time, so tests can point
them anywhere."""

import redis.asyncio as redis
from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorCollection
from pymongo.errors import ConnectionFailure, ExecutionTimeout, PyMongoError

from app.config import Settings

TASKS_COLLECTION = "tasks"


def create_mongo_client(settings: Settings) -> AsyncIOMotorClient:
    return AsyncIOMotorClient(
        settings.mongodb_url,
        serverSelectionTimeoutMS=settings.mongodb_timeout_ms,
        connectTimeoutMS=settings.mongodb_timeout_ms,
        socketTimeoutMS=settings.mongodb_socket_timeout_ms,
    )


def tasks_collection(client: AsyncIOMotorClient, settings: Settings) -> AsyncIOMotorCollection:
    return client[settings.mongodb_db][TASKS_COLLECTION]


def create_redis_client(settings: Settings, timeout_seconds: float | None = None) -> redis.Redis:
    timeout = settings.redis_timeout_seconds if timeout_seconds is None else timeout_seconds
    return redis.from_url(
        settings.redis_url,
        decode_responses=True,
        socket_timeout=timeout,
        socket_connect_timeout=timeout,
    )


def is_transient(error: PyMongoError) -> bool:
    """Errors that may succeed if tried again later: the server is unreachable,
    failing over, or too slow right now. Anything else is a real failure."""
    return isinstance(error, ConnectionFailure | ExecutionTimeout) or error.has_error_label(
        "RetryableWriteError"
    )
