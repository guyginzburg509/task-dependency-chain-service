import json

import pytest
from pydantic import ValidationError

from app.config import Settings
from app.models import MAX_VERSION, TITLE_MAX_LENGTH, Task, TaskEvent

BACKSLASH = bytes([92])


def parse(payload) -> TaskEvent:
    return TaskEvent.model_validate_json(json.dumps(payload))


def test_valid_event_with_all_fields():
    event = parse({"id": "a-1", "title": "T", "parent_task_id": "root_0", "version": 3})
    assert (event.id, event.title, event.parent_task_id, event.version) == ("a-1", "T", "root_0", 3)


def test_optional_fields_default_to_none_and_unknown_fields_are_ignored():
    event = parse({"id": "a", "title": "T", "extra": "ignored"})
    assert event.parent_task_id is None and event.version is None


@pytest.mark.parametrize(
    "payload",
    [
        {"title": "no id"},
        {"id": "a"},  # no title
        {"id": "", "title": "empty id"},
        {"id": "has space", "title": "bad charset"},
        {"id": "x" * 129, "title": "too long"},
        {"id": {"$ne": None}, "title": "operator injection"},
        {"id": "a", "title": "T", "parent_task_id": {"$gt": ""}},
        {"id": 123, "title": "number id"},
        {"id": "a", "title": "x" * (TITLE_MAX_LENGTH + 1)},
        {"id": "a", "title": "T", "version": -1},
        {"id": "a", "title": "T", "version": "2"},
        {"id": "a", "title": "T", "version": True},
        {"id": "a", "title": "T", "version": 1.5},
        {"id": "a", "title": "T", "version": MAX_VERSION + 1},  # beyond MongoDB's int64
        [1, 2],
        None,
    ],
)
def test_invalid_events_are_rejected(payload):
    with pytest.raises(ValidationError):
        parse(payload)


@pytest.mark.parametrize(
    "raw",
    [
        b"not json",
        b"",
        b'{"id": "a", "title": "' + bytes([0xFF, 0xFE]) + b'"}',  # invalid UTF-8
        b'{"id": "a", "title": "' + BACKSLASH + b'ud800"}',  # lone surrogate: not storable
    ],
)
def test_undecodable_payloads_are_rejected(raw):
    with pytest.raises(ValidationError):
        TaskEvent.model_validate_json(raw)


def test_largest_storable_version_is_accepted():
    assert parse({"id": "a", "title": "T", "version": MAX_VERSION}).version == MAX_VERSION


def test_empty_parent_means_a_root_task():
    assert parse({"id": "a", "title": "T", "parent_task_id": ""}).parent_task_id is None


def test_existing_task_model_is_unchanged():
    task = Task(title="T")
    assert task.id and task.parent_task_id is None


@pytest.mark.parametrize("field", ["chain_max_depth", "cache_ttl_seconds", "consumer_max_records"])
def test_settings_reject_non_positive_values(field):
    with pytest.raises(ValidationError):
        Settings(**{field: 0})
