import json
from datetime import datetime
from unittest.mock import AsyncMock, Mock

import pytest

import service
from database import get_items_repository
from main import app
from repository import ItemsRepository
from schemas import PredictRequest


@pytest.fixture
def items_repository():
    repository = Mock(spec=ItemsRepository)
    repository.get_prediction_data = AsyncMock()
    app.dependency_overrides[get_items_repository] = lambda: repository
    try:
        yield repository
    finally:
        app.dependency_overrides.pop(get_items_repository)


@pytest.fixture
def prediction_data():
    return PredictRequest(
        item_id=1, seller_id=2, is_verified_seller=False,
        name="Bicycle", description="Used bicycle", category=7, images_qty=0,
    )


@pytest.mark.parametrize(
    "verified,images,expected",
    [(True, 0, True), (True, 1, True), (False, 0, False), (False, 1, True)],
)
def test_result(client, items_repository, prediction_data, verified, images, expected):
    prediction_data.is_verified_seller = verified
    prediction_data.images_qty = images
    items_repository.get_prediction_data.return_value = prediction_data
    response = client.post("/simple_predict", json={"item_id": 1})
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    assert response.json() is expected
    items_repository.get_prediction_data.assert_awaited_once_with(1)


@pytest.mark.parametrize(
    "body",
    [
        {}, {"item_id": None}, {"item_id": 0}, {"item_id": -1},
        {"item_id": "1"}, {"item_id": True}, {"item_id": 1.0},
        {"item_id": 1.5}, {"item_id": []}, {"item_id": {}},
        {"item_id": 2_147_483_648}, {"item_id": 10**100},
        {"item_id": 1, "images_qty": 10}, [], 1, "text",
    ],
)
def test_invalid_input(client, items_repository, monkeypatch, body):
    predict = Mock()
    monkeypatch.setattr(service, "predict", predict)
    response = client.post("/simple_predict", json=body)
    assert response.status_code == 400
    assert response.json() == {"detail": "Invalid request data"}
    items_repository.get_prediction_data.assert_not_awaited()
    predict.assert_not_called()


@pytest.mark.parametrize("body", ["", "{broken", "null"])
def test_invalid_json(client, items_repository, body):
    response = client.post(
        "/simple_predict", content=body, headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 400
    items_repository.get_prediction_data.assert_not_awaited()


@pytest.mark.parametrize("item_id", [1, 2_147_483_647])
def test_not_found(client, items_repository, monkeypatch, item_id):
    items_repository.get_prediction_data.return_value = None
    predict = Mock()
    monkeypatch.setattr(service, "predict", predict)
    response = client.post("/simple_predict", json={"item_id": item_id})
    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}
    items_repository.get_prediction_data.assert_awaited_once_with(item_id)
    predict.assert_not_called()


@pytest.mark.parametrize("failure", ["database", "prediction"])
def test_internal_error(client, items_repository, prediction_data, monkeypatch, failure):
    items_repository.get_prediction_data.return_value = prediction_data
    error = RuntimeError("Private error detail")
    if failure == "database":
        items_repository.get_prediction_data.side_effect = error
    else:
        monkeypatch.setattr(service, "predict", Mock(side_effect=error))
    response = client.post("/simple_predict", json={"item_id": 1})
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_background_audit(client, items_repository, prediction_data, audit_log):
    items_repository.get_prediction_data.return_value = prediction_data
    response = client.post("/simple_predict", json={"item_id": 1})
    lines = audit_log.read_text().splitlines()
    assert len(lines) == 1
    entry = json.loads(lines[0])
    assert datetime.fromisoformat(entry.pop("timestamp")).tzinfo is not None
    assert entry == {"item_id": 1, "result": response.json(), "endpoint": "/simple_predict"}


def test_audit_failure_preserves_response(client, items_repository, prediction_data, audit_log):
    items_repository.get_prediction_data.return_value = prediction_data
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
