import json

import pytest

from app.models import TaskEvent
from scripts import produce_events as pe


def events(messages):
    return [json.loads(value) for _, value in messages]


def test_chain_is_in_order_root_first_and_keyed_by_id():
    messages = pe.build_messages("chain", "p", depth=3)
    assert [k for k, _ in messages] == ["p-0", "p-1", "p-2"]
    assert [e["parent_task_id"] for e in events(messages)] == [None, "p-0", "p-1"]
    for _, value in messages:
        TaskEvent.model_validate_json(value)  # every generated event is valid


def test_out_of_order_sends_the_leaf_first():
    assert [k for k, _ in pe.build_messages("out-of-order", "p", depth=3)] == ["p-2", "p-1", "p-0"]


def test_replay_sends_everything_twice():
    messages = pe.build_messages("replay", "p", depth=2)
    assert messages[:2] == messages[2:]


def test_stale_sends_the_newer_version_first():
    versions = [e["version"] for e in events(pe.build_messages("stale", "p"))]
    assert versions == [2, 1]


def test_cycle_scenario():
    parents = {e["id"]: e["parent_task_id"] for e in events(pe.build_messages("cycle", "p"))}
    assert parents == {"p-a": "p-b", "p-b": "p-a", "p-c": "p-a"}


def test_invalid_scenario_produces_rejected_payloads():
    for _, value in pe.build_messages("invalid", "p"):
        with pytest.raises(ValueError):
            TaskEvent.model_validate_json(value)


def test_random_is_reproducible_with_a_seed_and_includes_duplicates():
    first = pe.build_messages("random", "p", count=50, seed=1)
    assert first == pe.build_messages("random", "p", count=50, seed=1)
    assert len(first) == 55 and len({k for k, _ in first}) == 50


def test_unknown_scenario_is_rejected():
    with pytest.raises(ValueError):
        pe.build_messages("nope", "p")


def test_parse_args_defaults():
    args = pe.parse_args(["chain"])
    assert (args.scenario, args.depth, args.count, args.prefix) == ("chain", 5, 100, None)


@pytest.mark.parametrize(
    ("argv", "links"), [(["chain", "--depth", "2"], 2), (["random", "--count", "30"], 10)]
)
def test_main_publishes_and_prints_links(monkeypatch, capsys, argv, links):
    published = {}

    async def fake_publish(messages, bootstrap_servers, topic):
        published.update(messages=messages, topic=topic)

    monkeypatch.setattr(pe, "publish", fake_publish)
    messages = pe.main([*argv, "--topic", "t"])

    out = capsys.readouterr().out
    assert published == {"messages": messages, "topic": "t"}
    assert out.count("/dependencies") == links
    assert ("more" in out) == (links == pe.MAX_LINKS)
