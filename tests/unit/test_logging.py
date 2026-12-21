import json
import logging

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.logging_config import (
    REQUEST_ID_HEADER,
    JsonFormatter,
    configure_logging,
    request_context_middleware,
    request_id_var,
)


def record(msg="hello", exc_info=None, **extra):
    rec = logging.LogRecord("test", logging.INFO, __file__, 1, msg, (), exc_info)
    rec.__dict__.update(extra)
    return rec


def test_formatter_emits_json_with_extra_fields():
    line = json.loads(JsonFormatter().format(record(task_id="A", offset=3)))
    assert line["msg"] == "hello" and line["level"] == "INFO" and line["logger"] == "test"
    assert line["task_id"] == "A" and line["offset"] == 3
    assert "request_id" not in line and "ts" in line


def test_formatter_includes_request_id_and_exception():
    token = request_id_var.set("req-1")
    try:
        raise ValueError("boom")
    except ValueError:
        import sys

        line = json.loads(JsonFormatter().format(record(exc_info=sys.exc_info())))
    finally:
        request_id_var.reset(token)
    assert line["request_id"] == "req-1"
    assert "ValueError: boom" in line["exc_info"]


def test_configure_logging_is_idempotent_and_keeps_other_handlers():
    root = logging.getLogger()
    other = logging.NullHandler()
    root.addHandler(other)
    try:
        configure_logging("debug")
        configure_logging("info")
        ours = [h for h in root.handlers if isinstance(h.formatter, JsonFormatter)]
        assert len(ours) == 1 and other in root.handlers
        assert root.level == logging.INFO
        assert logging.getLogger("aiokafka").level == logging.WARNING
    finally:
        root.removeHandler(other)
        for handler in ours:
            root.removeHandler(handler)


@pytest.fixture
def client():
    app = FastAPI()
    app.middleware("http")(request_context_middleware)

    @app.get("/ok")
    async def ok():
        return {"request_id": request_id_var.get()}

    @app.get("/boom")
    async def boom():
        raise RuntimeError("boom")

    return TestClient(app, raise_server_exceptions=False)


def test_request_id_is_generated_and_returned(client, caplog):
    response = client.get("/ok")
    generated = response.headers[REQUEST_ID_HEADER]
    assert len(generated) == 32 and response.json() == {"request_id": generated}
    handled = [r for r in caplog.records if r.getMessage() == "request handled"]
    assert handled and handled[0].status == 200 and handled[0].path == "/ok"


def test_safe_incoming_request_id_is_kept(client):
    response = client.get("/ok", headers={REQUEST_ID_HEADER: "abc-123"})
    assert response.headers[REQUEST_ID_HEADER] == "abc-123"


def test_unsafe_incoming_request_id_is_replaced(client):
    response = client.get("/ok", headers={REQUEST_ID_HEADER: "bad id\twith tab"})
    assert response.headers[REQUEST_ID_HEADER] != "bad id\twith tab"


def test_unhandled_error_is_logged_and_returns_500(client, caplog):
    assert client.get("/boom").status_code == 500
    assert "request failed" in caplog.text
    assert request_id_var.get() is None
