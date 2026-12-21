import random

from app.chain import build_chain
from app.models import ChainStatus


def doc(task_id, parent=None):
    return {"id": task_id, "title": f"title {task_id}", "parent_task_id": parent}


def ids(chain):
    return [t.id for t in chain.dependencies]


def test_root_task_has_an_empty_complete_chain():
    chain = build_chain(doc("A"), [], max_depth=10)
    assert chain.status is ChainStatus.COMPLETE
    assert chain.dependencies == [] and chain.missing_task_id is None


def test_chain_is_ordered_from_immediate_dependency_to_root():
    ancestors = [doc("A"), doc("B", "A"), doc("C", "B")]
    chain = build_chain(doc("D", "C"), ancestors, max_depth=10)
    assert chain.status is ChainStatus.COMPLETE
    assert ids(chain) == ["C", "B", "A"]
    assert chain.dependencies[0].title == "title C"
    assert chain.dependencies[0].parent_task_id == "B"


def test_order_does_not_depend_on_the_order_of_fetched_documents():
    ancestors = [doc("A"), doc("B", "A"), doc("C", "B")]
    random.Random(7).shuffle(ancestors)
    assert ids(build_chain(doc("D", "C"), ancestors, max_depth=10)) == ["C", "B", "A"]


def test_missing_immediate_dependency_is_incomplete():
    chain = build_chain(doc("F", "D"), [], max_depth=10)
    assert chain.status is ChainStatus.INCOMPLETE
    assert chain.dependencies == [] and chain.missing_task_id == "D"


def test_missing_ancestor_further_up_returns_the_known_part():
    chain = build_chain(doc("F", "E"), [doc("E", "D")], max_depth=10)
    assert chain.status is ChainStatus.INCOMPLETE
    assert ids(chain) == ["E"] and chain.missing_task_id == "D"


def test_self_reference_is_a_cycle():
    chain = build_chain(doc("A", "A"), [doc("A", "A")], max_depth=10)
    assert chain.status is ChainStatus.CYCLE_DETECTED
    assert chain.dependencies == []


def test_cycle_through_the_task_itself_stops_before_repeating():
    chain = build_chain(doc("A", "B"), [doc("B", "A"), doc("A", "B")], max_depth=10)
    assert chain.status is ChainStatus.CYCLE_DETECTED
    assert ids(chain) == ["B"]


def test_cycle_above_the_task_is_detected():
    ancestors = [doc("A", "B"), doc("B", "A")]
    chain = build_chain(doc("X", "A"), ancestors, max_depth=10)
    assert chain.status is ChainStatus.CYCLE_DETECTED
    assert ids(chain) == ["A", "B"] and chain.missing_task_id is None


def test_chain_longer_than_max_depth_is_truncated():
    ancestors = [doc("A"), doc("B", "A"), doc("C", "B")]
    chain = build_chain(doc("D", "C"), ancestors, max_depth=2)
    assert chain.status is ChainStatus.TRUNCATED
    assert ids(chain) == ["C", "B"]


def test_chain_exactly_max_depth_long_is_complete():
    ancestors = [doc("A"), doc("B", "A")]
    chain = build_chain(doc("C", "B"), ancestors, max_depth=2)
    assert chain.status is ChainStatus.COMPLETE
    assert ids(chain) == ["B", "A"]
