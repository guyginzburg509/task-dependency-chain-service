"""Small in-memory stand-ins for the repository and the cache."""

from app.cache import CacheResult
from app.models import DependencyChain


class FakeRepository:
    def __init__(self, docs=None, error=None):
        self.docs = {d["id"]: d for d in (docs or [])}
        self.error = error
        self.ancestor_calls = 0

    async def get(self, task_id):
        if self.error:
            raise self.error
        return self.docs.get(task_id)

    async def get_with_ancestors(self, task_id, max_depth):
        self.ancestor_calls += 1
        if self.error:
            raise self.error
        task = self.docs.get(task_id)
        if task is None:
            return None
        return task, [d for d in self.docs.values() if d["id"] != task_id]


class FakeCache:
    def __init__(self, entries=None, result_when_missing=CacheResult.MISS):
        self.entries: dict[str, DependencyChain] = dict(entries or {})
        self.result_when_missing = result_when_missing
        self.stored: list[DependencyChain] = []
        self.invalidated: list[set[str]] = []

    async def get(self, task_id):
        if task_id in self.entries:
            return self.entries[task_id], CacheResult.HIT
        return None, self.result_when_missing

    async def set(self, chain):
        self.stored.append(chain)
        self.entries[chain.task_id] = chain

    async def invalidate(self, task_ids):
        self.invalidated.append(set(task_ids))
        return True


def doc(task_id, parent=None, title=None):
    return {"id": task_id, "title": title or f"title {task_id}", "parent_task_id": parent}
