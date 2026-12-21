"""MongoDB access for tasks: lookups, the ancestor query, and idempotent upserts."""

import asyncio
import logging
from collections.abc import Sequence
from enum import StrEnum
from typing import Any

from bson.errors import BSONError
from motor.motor_asyncio import AsyncIOMotorCollection
from pymongo import ASCENDING
from pymongo.errors import DuplicateKeyError, PyMongoError, WriteError

from app.db import is_transient
from app.models import TaskEvent

logger = logging.getLogger(__name__)

TASK_ID_INDEX = "uniq_task_id"
CHUNK_DEPTH = 1000

# Errors caused by the event itself: retrying the same event cannot succeed.
NON_STORABLE = (WriteError, BSONError, OverflowError)


class WriteResult(StrEnum):
    APPLIED = "applied"  # inserted, or the stored task changed
    DUPLICATE = "duplicate"  # the stored task already had exactly these values
    STALE = "stale"  # a newer version is already stored; the event was ignored
    REJECTED = "rejected"  # the store refused this event; it goes to the dead-letter topic


class TaskRepository:
    def __init__(
        self,
        collection: AsyncIOMotorCollection,
        write_concurrency: int = 32,
        query_timeout_ms: int | None = None,
        chunk_depth: int = CHUNK_DEPTH,
    ):
        self._col = collection
        self._write_slots = asyncio.Semaphore(write_concurrency)
        self._timeout_ms = query_timeout_ms  # server-side limit for chain reads
        self._chunk = chunk_depth

    async def ensure_indexes(self) -> None:
        """Idempotent. The unique index is what makes upserts by ``id`` safe."""
        await self._col.create_index([("id", ASCENDING)], unique=True, name=TASK_ID_INDEX)

    async def get(self, task_id: str) -> dict[str, Any] | None:
        return await self._col.find_one({"id": task_id}, {"_id": 0})

    async def get_with_ancestors(
        self, task_id: str, max_depth: int
    ) -> tuple[dict[str, Any], list[dict[str, Any]]] | None:
        """Return the task and up to ``max_depth`` of its ancestors.

        Ancestors are fetched with ``$graphLookup`` in chunks of ``chunk_depth``.
        Each chunk follows ``parent_task_id`` -> ``id`` inside the server, using
        the unique index on ``id`` at every hop. One query for the whole chain
        would put every ancestor into one result document, and a deep chain with
        long titles can exceed MongoDB's 16 MB document limit. Chunks keep each
        result small; a 10,000-deep chain takes 11 round trips.

        ``$graphLookup`` never visits a document twice, and the walk stops at a
        task already seen, so a cycle in the data cannot make it loop.
        """
        task = await self._col.find_one(
            {"id": task_id}, {"_id": 0, "id": 1, "parent_task_id": 1}, max_time_ms=self._timeout_ms
        )
        if task is None:
            return None
        ancestors: list[dict[str, Any]] = []
        seen = {task_id}
        next_id = task.get("parent_task_id")
        while next_id is not None and next_id not in seen and len(ancestors) < max_depth:
            remaining = max_depth - len(ancestors)
            chunk = await self._ancestor_chunk(next_id, min(self._chunk, remaining))
            if not chunk:
                break  # next_id has not arrived yet
            for doc in chunk:
                if doc["id"] not in seen:
                    seen.add(doc["id"])
                    ancestors.append(doc)
            next_id = max(chunk, key=lambda d: d["depth"]).get("parent_task_id")
        for doc in ancestors:
            del doc["depth"]
        return task, ancestors

    async def _ancestor_chunk(self, start_id: str, limit: int) -> list[dict[str, Any]]:
        """``start_id`` (depth 0) and its ancestors, at most ``limit`` tasks."""
        pipeline = [
            {"$match": {"id": start_id}},
            {"$limit": 1},
            {
                "$graphLookup": {
                    "from": self._col.name,
                    "startWith": "$id",
                    "connectFromField": "parent_task_id",
                    "connectToField": "id",
                    "as": "chain",
                    "maxDepth": limit - 1,
                    "depthField": "depth",
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "chain.id": 1,
                    "chain.title": 1,
                    "chain.parent_task_id": 1,
                    "chain.depth": 1,
                }
            },
        ]
        options = {"maxTimeMS": self._timeout_ms} if self._timeout_ms else {}
        cursor = self._col.aggregate(pipeline, **options)
        docs = await cursor.to_list(length=1)
        return docs[0]["chain"] if docs else []

    async def apply_event(self, event: TaskEvent) -> WriteResult:
        """Idempotent upsert keyed by ``id``.

        With a ``version``, the filter only matches a stored task whose version
        is not newer. If a newer one exists, the filter misses, the upsert tries
        to insert, and the unique index rejects it: the event is stale.

        An event the store refuses for a reason that retrying cannot fix is
        returned as REJECTED, so one bad event cannot block the partition.
        """
        try:
            return await self._apply(event)
        except NON_STORABLE as error:
            if isinstance(error, PyMongoError) and is_transient(error):
                raise
            logger.warning(
                "event rejected by the task store",
                extra={"task_id": event.id, "error": repr(error)},
            )
            return WriteResult.REJECTED

    async def _apply(self, event: TaskEvent) -> WriteResult:
        fields: dict[str, Any] = {"title": event.title, "parent_task_id": event.parent_task_id}
        query: dict[str, Any] = {"id": event.id}
        if event.version is not None:
            fields["version"] = event.version
            query["$or"] = [{"version": {"$lte": event.version}}, {"version": None}]

        try:
            return await self._upsert(query, fields)
        except DuplicateKeyError:
            # Either another consumer inserted this id at the same moment (the
            # retry will now match it), or a newer version is stored.
            pass
        try:
            return await self._upsert(query, fields)
        except DuplicateKeyError:
            return WriteResult.STALE

    async def apply_events(self, events: Sequence[TaskEvent]) -> list[WriteResult]:
        """Apply a batch: events for the same task in arrival order, different
        tasks concurrently. This gives the same result as applying the events one
        by one. Returns one result per event, in input order."""
        groups: dict[str, list[int]] = {}
        for index, event in enumerate(events):
            groups.setdefault(event.id, []).append(index)
        results: list[WriteResult | None] = [None] * len(events)

        async def apply_group(indices: list[int]) -> None:
            async with self._write_slots:
                for index in indices:
                    results[index] = await self.apply_event(events[index])

        # Let every write finish before reporting a failure, so no write is
        # left running in the background while the caller retries the batch.
        outcomes = await asyncio.gather(
            *(apply_group(indices) for indices in groups.values()), return_exceptions=True
        )
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                raise outcome
        return results  # type: ignore[return-value]

    async def _upsert(self, query: dict[str, Any], fields: dict[str, Any]) -> WriteResult:
        result = await self._col.update_one(query, {"$set": fields}, upsert=True)
        if result.upserted_id is not None or result.modified_count:
            return WriteResult.APPLIED
        return WriteResult.DUPLICATE
