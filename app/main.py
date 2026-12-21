import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pymongo.errors import PyMongoError

from app.cache import ChainCache, CircuitBreaker
from app.config import Settings
from app.config import settings as default_settings
from app.db import create_mongo_client, create_redis_client, tasks_collection
from app.logging_config import configure_logging, request_context_middleware
from app.repository import TaskRepository
from app.routes.tasks import router as tasks_router
from app.service import DependencyService

logger = logging.getLogger(__name__)


def create_app(settings: Settings = default_settings) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        mongo = create_mongo_client(settings)
        redis_client = create_redis_client(settings)
        repository = TaskRepository(
            tasks_collection(mongo, settings), query_timeout_ms=settings.mongodb_query_timeout_ms
        )
        try:
            await repository.ensure_indexes()
        except PyMongoError as error:
            # Start anyway: cached chains can still be served, and the consumer
            # creates the index as well once MongoDB is reachable.
            logger.warning("could not ensure indexes at startup", extra={"error": repr(error)})
        breaker = CircuitBreaker(settings.circuit_failure_threshold, settings.circuit_reset_seconds)
        cache = ChainCache(redis_client, settings.cache_ttl_seconds, breaker)
        app.state.repository = repository
        app.state.dependency_service = DependencyService(
            repository, cache, settings.chain_max_depth
        )
        logger.info("api started")
        try:
            yield
        finally:
            mongo.close()
            await redis_client.aclose()
            logger.info("api stopped")

    configure_logging(settings.log_level)
    app = FastAPI(title="Task Dependency Service", lifespan=lifespan)
    app.middleware("http")(request_context_middleware)
    app.include_router(tasks_router)
    return app


app = create_app()
