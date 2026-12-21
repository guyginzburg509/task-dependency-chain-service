from typing import Annotated

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

Positive = Annotated[int, Field(gt=0)]
PositiveSeconds = Annotated[float, Field(gt=0)]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Connections
    mongodb_url: str = "mongodb://localhost:27017"
    mongodb_db: str = "taskdb"
    mongodb_timeout_ms: Positive = 2000  # server selection and connect
    mongodb_socket_timeout_ms: Positive = 10_000  # no request waits forever on a slow server
    mongodb_query_timeout_ms: Positive = 5_000  # server-side limit for chain queries
    redis_url: str = "redis://localhost:6379"
    redis_timeout_seconds: PositiveSeconds = 0.05
    kafka_bootstrap_servers: str = "localhost:9092"

    # Kafka
    kafka_topic: str = "tasks.events"
    kafka_dlq_topic: str = "tasks.events.dlq"
    kafka_group_id: str = "task-service"
    consumer_max_records: Positive = 500
    consumer_retry_base_seconds: PositiveSeconds = 0.5
    consumer_retry_max_seconds: PositiveSeconds = 30.0

    # Dependency chain
    chain_max_depth: Positive = 10_000
    cache_ttl_seconds: Positive = 60
    circuit_failure_threshold: Positive = 3
    circuit_reset_seconds: PositiveSeconds = 30.0

    log_level: str = "INFO"


settings = Settings()
