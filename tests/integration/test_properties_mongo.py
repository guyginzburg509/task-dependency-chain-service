"""Property: whatever order events arrive in, however often they are repeated,
and however they are split into batches, the stored tasks and every chain
equal what a simple in-memory model says they should be.

Runs against real MongoDB, because that is where the write semantics live.
"""

import asyncio
import uuid

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from motor.motor_asyncio import AsyncIOMotorClient

from app.chain import build_chain
from app.models import ChainStatus, TaskEvent
from app.repository import TaskRepository


@st.composite
def histories(draw):
    """Up to 8 tasks, each with 1-3 versions. Each version may re-parent the task
    to an earlier task, to nothing, or to a task that never arrives."""
    size = draw(st.integers(min_value=1, max_value=8))
    events, latest = [], {}
    for i in range(size):
        parents = st.one_of(
            st.none(),
            st.just(f"ghost{i}"),
            *([st.integers(0, i - 1).map(lambda j: f"n{j}")] if i else []),
        )
        for version in range(1, draw(st.integers(min_value=1, max_value=3)) + 1):
            event = TaskEvent(
                id=f"n{i}", title=f"n{i} v{version}", parent_task_id=draw(parents), version=version
            )
            events.append(event)
            latest[event.id] = event
    duplicates = draw(st.lists(st.sampled_from(events), max_size=len(events)))
    arrival = draw(st.permutations(events + duplicates))
    cuts = sorted(draw(st.lists(st.integers(0, len(arrival)), max_size=4)))
    batches = [arrival[a:b] for a, b in zip([0, *cuts], [*cuts, len(arrival)], strict=True)]
    return latest, [b for b in batches if b]


def expected_chain(latest, task_id):
    chain, current = [], latest[task_id].parent_task_id
    while current is not None:
        if current not in latest:
            return chain, ChainStatus.INCOMPLETE
        chain.append(current)
        current = latest[current].parent_task_id
    return chain, ChainStatus.COMPLETE


async def check_history(mongo_url, latest, batches):
    client = AsyncIOMotorClient(mongo_url)
    db_name = f"prop_{uuid.uuid4().hex[:10]}"
    try:
        repo = TaskRepository(client[db_name]["tasks"])
        await repo.ensure_indexes()
        for batch in batches:
            await repo.apply_events(batch)

        stored = await client[db_name]["tasks"].find({}, {"_id": 0}).to_list(None)
        assert {d["id"]: (d["title"], d["parent_task_id"]) for d in stored} == {
            e.id: (e.title, e.parent_task_id) for e in latest.values()
        }
        for task_id in latest:
            task, ancestors = await repo.get_with_ancestors(task_id, 100)
            chain = build_chain(task, ancestors, 100)
            ids, status = expected_chain(latest, task_id)
            assert ([t.id for t in chain.dependencies], chain.status) == (ids, status)
    finally:
        await client.drop_database(db_name)
        client.close()


@settings(
    max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
@given(histories())
def test_any_arrival_order_with_replays_converges_to_the_latest_state(mongo_url, history):
    latest, batches = history
    asyncio.run(check_history(mongo_url, latest, batches))
