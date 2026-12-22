import json
from datetime import datetime
from unittest.mock import Mock

import pytest

from main import app
from repositories.moderation import ModerationRepository
from routes.dependencies import get_moderation_repository
from services import model as service


@pytest.fixture
def moderation():
    repository = Mock(spec=ModerationRepository)
    app.dependency_overrides[get_moderation_repository] = lambda: repository
    try:
        yield repository
    finally:
        app.dependency_overrides.pop(get_moderation_repository)


@pytest.mark.parametrize("expected", [True, False])
def test_result(client, moderation, expected):
    moderation.get_prediction.return_value = expected
    response = client.post("/simple_predict", json={"item_id": 1})
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    assert response.json() is expected
    moderation.get_prediction.assert_awaited_once_with(1, service.predict_with_delay)


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"item_id": None},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": "1"},
        {"item_id": True},
        {"item_id": 1.0},
        {"item_id": 1.5},
        {"item_id": []},
        {"item_id": {}},
        {"item_id": 2_147_483_648},
        {"item_id": 10**100},
        {"item_id": 1, "images_qty": 10},
        [],
        1,
        "text",
    ],
)
def test_invalid_input(client, moderation, monkeypatch, body):
    predict = Mock()
    monkeypatch.setattr(service, "predict", predict)
    response = client.post("/simple_predict", json=body)
    assert response.status_code == 400
    assert response.json() == {"detail": "Invalid request data"}
    moderation.get_prediction.assert_not_awaited()
    predict.assert_not_called()


@pytest.mark.parametrize("body", ["", "{broken", "null"])
def test_invalid_json(client, moderation, body):
    response = client.post(
        "/simple_predict",
        content=body,
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 400
    moderation.get_prediction.assert_not_awaited()


@pytest.mark.parametrize("item_id", [1, 2_147_483_647])
def test_not_found(client, moderation, monkeypatch, item_id):
    moderation.get_prediction.return_value = None
    predict = Mock()
    monkeypatch.setattr(service, "predict", predict)
    response = client.post("/simple_predict", json={"item_id": item_id})
    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}
    moderation.get_prediction.assert_awaited_once_with(item_id, service.predict_with_delay)
    predict.assert_not_called()


def test_internal_error(client, moderation):
    moderation.get_prediction.side_effect = RuntimeError("Private error detail")
    response = client.post("/simple_predict", json={"item_id": 1})
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_background_audit(client, moderation, audit_log):
    moderation.get_prediction.return_value = False
    response = client.post("/simple_predict", json={"item_id": 1})
    lines = audit_log.read_text().splitlines()
    assert len(lines) == 1
    entry = json.loads(lines[0])
    assert datetime.fromisoformat(entry.pop("timestamp")).tzinfo is not None
    assert entry.pop("trace_id") == response.headers["X-Request-ID"]
    assert entry == {"item_id": 1, "result": response.json(), "endpoint": "/simple_predict"}


def test_audit_failure_preserves_response(client, moderation, audit_log):
    moderation.get_prediction.return_value = False
    audit_log.mkdir(parents=True)
    response = client.post("/simple_predict", json={"item_id": 1})
    assert response.status_code == 200
    assert response.json() is False


def test_documentation(client):
    schema = client.get("/openapi.json").json()
    operation = schema["paths"]["/simple_predict"]["post"]
    assert {"200", "400", "404", "500"} <= operation["responses"].keys()
    assert "422" not in operation["responses"]
    assert operation["responses"]["200"]["content"]["application/json"]["schema"]["type"] == "boolean"
    request = schema["components"]["schemas"]["SimplePredictRequest"]
    assert request["required"] == ["item_id"]
    assert request["additionalProperties"] is False
