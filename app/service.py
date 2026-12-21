import logging

from app.cache import ChainCache
from app.chain import build_chain
from app.models import ChainStatus, DependencyChain
from app.repository import TaskRepository

logger = logging.getLogger(__name__)


class DependencyService:
    """Cache-aside around the repository. Only complete chains are cached, so a
    chain that was incomplete is correct as soon as the missing task arrives."""

    def __init__(self, repository: TaskRepository, cache: ChainCache, max_depth: int):
        self._repository = repository
        self._cache = cache
        self._max_depth = max_depth

    async def get_chain(self, task_id: str) -> DependencyChain | None:
        """Return the chain, or None if the task does not exist.

        MongoDB errors propagate: the caller decides how to report them.
        """
        chain, cache_result = await self._cache.get(task_id)
        if chain is None:
            found = await self._repository.get_with_ancestors(task_id, self._max_depth)
            if found is None:
                return None
            task, ancestors = found
            chain = build_chain(task, ancestors, self._max_depth)
            if chain.status is ChainStatus.COMPLETE:
                await self._cache.set(chain)
            elif chain.status is ChainStatus.CYCLE_DETECTED:
                logger.warning(
                    "cycle detected in dependency data",
                    extra={"task_id": task_id, "length": len(chain.dependencies)},
                )

        logger.info(
            "chain resolved",
            extra={
                "task_id": task_id,
                "status": chain.status.value,
                "length": len(chain.dependencies),
                "cache": cache_result.value,
            },
        )
        return chain
