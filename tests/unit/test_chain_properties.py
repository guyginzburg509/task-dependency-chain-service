"""Property-based checks of chain building over arbitrary parent graphs,
including cycles and dangling pointers."""

from hypothesis import given
from hypothesis import strategies as st

from app.chain import build_chain
from app.models import ChainStatus

NAMES = [f"t{i}" for i in range(8)]


@st.composite
def graphs(draw):
    """Some known tasks, each pointing at any name (known, unknown or itself) or at nothing."""
    known = draw(st.lists(st.sampled_from(NAMES), min_size=1, unique=True))
    parent = st.one_of(st.none(), st.sampled_from(NAMES))
    store = {name: {"id": name, "title": name, "parent_task_id": draw(parent)} for name in known}
    start = draw(st.sampled_from(known))
    max_depth = draw(st.integers(min_value=1, max_value=10))
    return store, start, max_depth


@given(graphs())
def test_chain_follows_parent_pointers_and_never_repeats(graph):
    store, start, max_depth = graph
    task = store[start]
    # $graphLookup may return the task itself when the data has a cycle.
    chain = build_chain(task, list(store.values()), max_depth)
    chain_ids = [t.id for t in chain.dependencies]

    # Never longer than allowed, never repeats a task, never contains the task itself.
    assert len(chain_ids) <= max_depth
    assert len(set(chain_ids)) == len(chain_ids)
    assert start not in chain_ids

    # Each element is the parent of the one before it.
    previous = task
    for element in chain.dependencies:
        assert previous["parent_task_id"] == element.id
        previous = store[element.id]

    # The status describes exactly why the walk stopped.
    next_id = previous["parent_task_id"]
    if chain.status is ChainStatus.COMPLETE:
        assert next_id is None
    elif chain.status is ChainStatus.INCOMPLETE:
        assert next_id == chain.missing_task_id and next_id not in store
    elif chain.status is ChainStatus.CYCLE_DETECTED:
        assert next_id == start or next_id in chain_ids
    else:
        assert chain.status is ChainStatus.TRUNCATED
        assert len(chain_ids) == max_depth and next_id is not None
