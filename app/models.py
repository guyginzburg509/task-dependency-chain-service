import uuid
from enum import StrEnum
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

TASK_ID_PATTERN = r"^[A-Za-z0-9_-]+$"
TASK_ID_MAX_LENGTH = 128
TITLE_MAX_LENGTH = 512
MAX_VERSION = 2**63 - 1

TaskId = Annotated[
    str,
    StringConstraints(min_length=1, max_length=TASK_ID_MAX_LENGTH, pattern=TASK_ID_PATTERN),
]


class Task(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    title: str
    parent_task_id: str | None = None


class TaskEvent(BaseModel):
    """A task event as it arrives on the Kafka topic.

    Kept separate from ``Task`` on purpose: here ``id`` is required, and strict
    types reject objects such as ``{"$ne": null}`` before they reach MongoDB.
    """

    model_config = ConfigDict(strict=True, frozen=True, extra="ignore")

    id: TaskId
    title: Annotated[str, StringConstraints(max_length=TITLE_MAX_LENGTH)]
    parent_task_id: TaskId | None = None
    # MongoDB stores at most a signed 64-bit integer; a larger value would fail
    # at write time and block the partition.
    version: Annotated[int, Field(ge=0, le=MAX_VERSION)] | None = None

    @field_validator("parent_task_id", mode="before")
    @classmethod
    def empty_parent_means_none(cls, value: object) -> object:
        """Some upstream tools send "" for "no dependency". Treat it as a root
        instead of rejecting the whole task."""
        return None if value == "" else value


class ChainStatus(StrEnum):
    COMPLETE = "complete"
    INCOMPLETE = "incomplete"
    CYCLE_DETECTED = "cycle_detected"
    TRUNCATED = "truncated"


class DependencyChain(BaseModel):
    task_id: str
    status: ChainStatus
    dependencies: list[Task]
    missing_task_id: str | None = None
