"""Builds an ordered dependency chain from a task and its fetched ancestors.

Pure function, no I/O. The repository fetches the ancestors in one
``$graphLookup`` query; this module decides what they mean.
"""

from collections.abc import Mapping, Sequence
from typing import Any

from app.models import ChainStatus, DependencyChain, Task


def build_chain(
    task: Mapping[str, Any],
    ancestors: Sequence[Mapping[str, Any]],
    max_depth: int,
) -> DependencyChain:
    """Walk the parent pointers from ``task`` using only the fetched ``ancestors``.

    The chain is ordered from the immediate dependency to the root. The walk
    follows the pointers instead of trusting ``$graphLookup``'s depth field, so
    the result is correct whatever order the documents come back in.

    The walk stops at the first of:
    - a root (``parent_task_id`` is null): COMPLETE
    - a task already visited, or the task itself: CYCLE_DETECTED
    - ``max_depth`` dependencies collected: TRUNCATED
    - a pointer to a task we do not have yet: INCOMPLETE
    """
    by_id = {doc["id"]: doc for doc in ancestors}
    task_id = task["id"]
    seen = {task_id}
    chain: list[Task] = []
    current = task.get("parent_task_id")

    def result(status: ChainStatus, missing: str | None = None) -> DependencyChain:
        return DependencyChain(
            task_id=task_id, status=status, dependencies=chain, missing_task_id=missing
        )

    while current is not None:
        if current in seen:
            return result(ChainStatus.CYCLE_DETECTED)
        if len(chain) >= max_depth:
            return result(ChainStatus.TRUNCATED)
        doc = by_id.get(current)
        if doc is None:
            return result(ChainStatus.INCOMPLETE, missing=current)
        chain.append(
            Task(id=doc["id"], title=doc["title"], parent_task_id=doc.get("parent_task_id"))
        )
        seen.add(current)
        current = doc.get("parent_task_id")

    return result(ChainStatus.COMPLETE)
