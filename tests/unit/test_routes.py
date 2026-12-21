"""HTTP behaviour with the service and repository replaced by fakes.
The app's lifespan is not run here (no ``with TestClient``)."""

import pytest
from fastapi.testclient import TestClient
from pymongo.errors import ExecutionTimeout, OperationFailure, ServerSelectionTimeoutError

from app.main import create_app
from app.routes.tasks import get_dependency_service, get_repository
from app.service import DependencyService
from tests.fakes import FakeCache, FakeRepository, doc


@pytest.fixture
def make_client():
    def make(repo):
        app = create_app()
        service = DependencyService(repo, FakeCache(), max_depth=10)
        app.dependency_overrides[get_repository] = lambda: repo
        app.dependency_overrides[get_dependency_service] = lambda: service
        return TestClient(app)

    return make


def test_dependencies_of_a_task(make_client):
    client = make_client(FakeRepository([doc("A"), doc("B", "A"), doc("C", "B")]))
    response = client.get("/tasks/C/dependencies")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": "C",
        "status": "complete",
        "dependencies": [
            {"id": "B", "title": "title B", "parent_task_id": "A"},
            {"id": "A", "title": "title A", "parent_task_id": None},
        ],
        "missing_task_id": None,
    }


def test_root_task_returns_an_empty_chain(make_client):
    response = make_client(FakeRepository([doc("A")])).get("/tasks/A/dependencies")
    assert response.status_code == 200
    assert response.json()["dependencies"] == []


def test_incomplete_chain_names_the_missing_task(make_client):
    response = make_client(FakeRepository([doc("F", "D")])).get("/tasks/F/dependencies")
    assert response.status_code == 200
    assert response.json()["status"] == "incomplete"
    assert response.json()["missing_task_id"] == "D"


def test_unknown_task_is_404(make_client):
    response = make_client(FakeRepository()).get("/tasks/nope/dependencies")
    assert response.status_code == 404
    assert response.json() == {"detail": "Task not found"}


@pytest.mark.parametrize("task_id", ["bad%20id", "x" * 129, "a%24b"])
def test_invalid_task_id_is_422(make_client, task_id):
    assert make_client(FakeRepository()).get(f"/tasks/{task_id}/dependencies").status_code == 422


@pytest.mark.parametrize(
    "error", [ServerSelectionTimeoutError("down"), ExecutionTimeout("query too slow")]
)
def test_store_unavailable_is_503_with_retry_after(make_client, caplog, error):
    client = make_client(FakeRepository(error=error))
    response = client.get("/tasks/A/dependencies")
    assert response.status_code == 503
    assert response.headers["Retry-After"] == "5"
    assert "task store unavailable" in caplog.text


def test_existing_get_task_endpoint_is_unchanged(make_client):
    client = make_client(FakeRepository([doc("A")]))
    assert client.get("/tasks/A").json() == {"id": "A", "title": "title A", "parent_task_id": None}
    assert client.get("/tasks/nope").status_code == 404


def test_a_permanent_store_error_is_a_500_not_a_retry_hint(make_client):
    app_client = make_client(FakeRepository(error=OperationFailure("bad query", code=2)))
    client = TestClient(app_client.app, raise_server_exceptions=False)
    response = client.get("/tasks/A/dependencies")
    assert response.status_code == 500 and "Retry-After" not in response.headers
