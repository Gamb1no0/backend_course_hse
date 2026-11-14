from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

import repository
import service
from main import app


@pytest.fixture
def client():
    # This option lets tests inspect 500 responses instead of re-raising errors.
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client


@pytest.fixture
def payload():
    return {
        "seller_id": 42,
        "is_verified_seller": False,
        "item_id": 1001,
        "name": "Bicycle",
        "description": "Used city bicycle",
        "category": 7,
        "images_qty": 1,
    }


@pytest.mark.parametrize(
    "verified,images,expected",
    [(True, 0, True), (True, 1, True), (False, 0, False), (False, 1, True)],
)
def test_service_rule(verified, images, expected):
    assert service.predict(verified, images) is expected


@pytest.mark.parametrize(
    "verified,images,expected",
    [(True, 0, True), (True, 2, True), (False, 0, False), (False, 1, True)],
)
def test_api_result(client, payload, verified, images, expected):
    payload.update(is_verified_seller=verified, images_qty=images)
    response = client.post("/predict", json=payload)
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    assert response.json() is expected


FIELDS = ["seller_id", "is_verified_seller", "item_id", "name", "description", "category", "images_qty"]


@pytest.mark.parametrize("field", FIELDS)
def test_required_fields(client, payload, field):
    del payload[field]
    assert client.post("/predict", json=payload).status_code == 400


@pytest.mark.parametrize("field", FIELDS)
def test_null_fields(client, payload, field):
    payload[field] = None
    assert client.post("/predict", json=payload).status_code == 400


@pytest.mark.parametrize(
    "field,value",
    [
        ("seller_id", "42"), ("seller_id", True), ("seller_id", 1.5),
        ("is_verified_seller", "true"), ("is_verified_seller", 1),
        ("item_id", "1001"), ("category", "7"),
        ("name", 123), ("description", []),
        ("images_qty", "3"), ("images_qty", 1.5),
        ("images_qty", True), ("images_qty", -1),
    ],
)
def test_invalid_values(client, payload, field, value):
    payload[field] = value
    assert client.post("/predict", json=payload).status_code == 400


@pytest.mark.parametrize("body", ["", "{broken", "[]", "null", "42", '"text"'])
def test_invalid_body(client, body):
    response = client.post("/predict", content=body, headers={"Content-Type": "application/json"})
    assert response.status_code == 400
    assert response.json() == {"detail": "Invalid request data"}


def test_validation_stops_prediction(client, payload, monkeypatch):
    prediction = Mock()
    monkeypatch.setattr(service, "predict", prediction)
    payload["images_qty"] = -3
    assert client.post("/predict", json=payload).status_code == 400
    prediction.assert_not_called()


@pytest.mark.parametrize("module,function", [(service, "predict"), (repository, "get_min_images")])
def test_internal_error(client, payload, monkeypatch, module, function):
    failing_function = Mock(side_effect=RuntimeError("Private error detail"))
    monkeypatch.setattr(module, function, failing_function)
    response = client.post("/predict", json=payload)
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_documentation(client):
    assert client.get("/docs").status_code == 200
    schema = client.get("/openapi.json").json()
    assert set(schema["paths"]) == {"/predict"}
    responses = schema["paths"]["/predict"]["post"]["responses"]
    assert {"200", "400", "500"} <= responses.keys()
    assert "422" not in responses
    assert responses["200"]["content"]["application/json"]["schema"]["type"] == "boolean"
