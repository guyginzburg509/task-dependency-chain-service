import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Request
from pymongo.errors import PyMongoError

from app.db import is_transient
from app.models import TASK_ID_MAX_LENGTH, TASK_ID_PATTERN, DependencyChain, Task
from app.repository import TaskRepository
from app.service import DependencyService

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/tasks", tags=["tasks"])

RETRY_AFTER_SECONDS = "5"


def get_repository(request: Request) -> TaskRepository:
    return request.app.state.repository


def get_dependency_service(request: Request) -> DependencyService:
    return request.app.state.dependency_service


@router.get("/{task_id}", response_model=Task)
async def get_task(task_id: str, repository: Annotated[TaskRepository, Depends(get_repository)]):
    doc = await repository.get(task_id)
    if not doc:
        raise HTTPException(status_code=404, detail="Task not found")
    return Task(**doc)


@router.get(
    "/{task_id}/dependencies",
    response_model=DependencyChain,
    responses={
        404: {"description": "Task not found"},
        503: {"description": "Task store temporarily unavailable"},
    },
)
async def get_task_dependencies(
    task_id: Annotated[
        str, Path(min_length=1, max_length=TASK_ID_MAX_LENGTH, pattern=TASK_ID_PATTERN)
    ],
    service: Annotated[DependencyService, Depends(get_dependency_service)],
):
    """The ordered chain of tasks this task depends on: its immediate dependency
    first, the root last. See ``status`` for incomplete or cyclic data."""
    try:
        chain = await service.get_chain(task_id)
    except PyMongoError as error:
        if not is_transient(error):
            raise  # a real failure: logged with its traceback and returned as 500
        logger.error("task store unavailable", extra={"task_id": task_id, "error": repr(error)})
        raise HTTPException(
            status_code=503,
            detail="Task store temporarily unavailable",
            headers={"Retry-After": RETRY_AFTER_SECONDS},
        ) from error
    if chain is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return chain
