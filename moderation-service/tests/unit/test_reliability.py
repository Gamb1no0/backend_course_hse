import asyncio
from contextlib import nullcontext
from unittest.mock import AsyncMock, Mock

import asyncpg
import pytest
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from clients.postgres.pool import ACQUIRE_TIMEOUT_S
from main import app
from services import model as service

ITEM = {
    "seller_id": 1,
    "item_id": 3,
    "is_verified_seller": False,
    "name": "Bike",
    "category": 7,
    "description": "",
    "images_qty": 0,
}


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


@pytest.fixture
def dependencies(client):
    conn = Mock(spec=asyncpg.Connection)
    conn.fetchrow.return_value = ITEM
    conn.fetchval.return_value = 1
    conn.transaction.return_value = nullcontext()
    pool = Mock(spec=asyncpg.Pool)
    pool.acquire = AsyncMock(return_value=conn)
    pool.release = AsyncMock()
    app.state.pool = pool
    redis = app.state.prediction_cache.redis
    redis.get.return_value = None
    return pool, conn, redis


def test_route_template_and_unmatched(client, dependencies):
    _, conn, _ = dependencies
    conn.fetchrow.return_value = None
    path = "/moderation_result/{task_id}"
    labels = dict(path=path, method="GET", status="404")
    unknown = dict(labels, path="unmatched")
    before = sample("http_requests_total", **labels)
    unmatched = sample("http_requests_total", **unknown)
    histogram = sample("http_request_duration_seconds_count", method="GET", path=path)
    for task in (1, 2):
        url = f"/moderation_result/{task}"
        assert client.get(url).status_code == 404
        assert REGISTRY.get_sample_value("http_requests_total", dict(labels, path=url)) is None
    assert client.get("/does-not-exist/123").status_code == 404
    assert sample("http_requests_total", **labels) - before == 2
    assert sample("http_requests_total", **unknown) - unmatched == 1
    assert sample("http_request_duration_seconds_count", method="GET", path=path) - histogram == 2


def test_exception_still_counted(client, dependencies):
    _, conn, _ = dependencies
    conn.fetchrow.side_effect = RuntimeError("internal detail")
    labels = dict(method="POST", path="/simple_predict", status="500")
    before = sample("http_requests_total", **labels)
    active = sample("http_in_flight_requests")
    response = client.post("/simple_predict", json={"item_id": 3}, headers={"X-Request-ID": "trace-1"})
    assert response.status_code == 500
    assert response.headers["X-Request-ID"] == "trace-1"
    assert sample("http_requests_total", **labels) - before == 1
    assert sample("http_in_flight_requests") == active


@pytest.mark.parametrize("path,body", [("/predict", ITEM), ("/simple_predict", {"item_id": 3})])
def test_model_timeout(client, dependencies, monkeypatch, path, body):
    monkeypatch.setattr(service, "sleep", asyncio.sleep)
    monkeypatch.setattr(service, "MODEL_DELAY_MIN_S", 0.05)
    monkeypatch.setattr(service, "MODEL_DELAY_MAX_S", 0.05)
    monkeypatch.setattr(service, "MODEL_TIMEOUT_S", 0.005)
    before = sample("model_predictions_total", result="timeout")
    active = sample("model_in_flight")
    response = client.post(path, json=body)
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", result="timeout") - before == 1
    assert sample("model_in_flight") == active
    dependencies[2].set.assert_not_awaited()


def test_model_failure_and_recovery(client, dependencies, monkeypatch):
    before = sample("model_predictions_total", result="error")
    with monkeypatch.context() as patch:
        patch.setattr(service, "MODEL_FAILURE_RATE", 1)
        assert client.post("/predict", json=ITEM).status_code == 503
    assert sample("model_predictions_total", result="error") - before == 1
    assert client.post("/predict", json=ITEM).status_code == 200


def test_bulkhead(client, monkeypatch, model_sleep):
    monkeypatch.setattr(service, "slots", asyncio.Semaphore(0))
    monkeypatch.setattr(service, "MODEL_QUEUE_TIMEOUT_S", 0.005)
    before = sample("model_rejected_total")
    response = client.post("/predict", json=ITEM)
    assert response.status_code == 503
    assert int(response.headers["Retry-After"]) > 0
    assert sample("model_rejected_total") - before == 1
    model_sleep.assert_not_awaited()


@pytest.mark.parametrize("operation", ["get", "set"])
def test_cache_error_and_recovery(client, dependencies, operation, model_sleep):
    pool, _, redis = dependencies
    getattr(redis, operation).side_effect = ConnectionError("offline")
    before = sample("cache_requests_total", result="error")
    response = client.post("/simple_predict", json={"item_id": 3})
    assert response.status_code == 200 and response.json() is False
    assert sample("cache_requests_total", result="error") - before == 1
    assert pool.acquire.await_count == pool.release.await_count
    getattr(redis, operation).side_effect = None
    redis.get.return_value = "false"
    hit = sample("cache_requests_total", result="hit")
    assert client.post("/simple_predict", json={"item_id": 3}).json() is False
    assert sample("cache_requests_total", result="hit") - hit == 1
    model_sleep.assert_awaited_once()


def test_pool_timeout(client, dependencies):
    pool, _, _ = dependencies
    pool.acquire.side_effect = TimeoutError
    before = sample("db_acquire_timeouts_total")
    assert client.post("/simple_predict", json={"item_id": 3}).status_code == 503
    pool.acquire.assert_awaited_once_with(timeout=ACQUIRE_TIMEOUT_S)
    assert sample("db_acquire_timeouts_total") - before == 1


@pytest.mark.parametrize(
    "db_ok,redis_ok,code,status,dependency",
    [
        (True, True, 200, "ok", None),
        (False, True, 503, "unavailable", "postgresql"),
        (True, False, 200, "degraded", "redis"),
        (False, False, 503, "unavailable", "postgresql"),
    ],
)
def test_probes_are_excluded(client, dependencies, db_ok, redis_ok, code, status, dependency):
    pool, conn, redis = dependencies
    if not db_ok:
        conn.fetchval.side_effect = TimeoutError
    if not redis_ok:
        redis.ping.side_effect = ConnectionError
    assert client.get("/health/live").status_code == 200
    pool.acquire.assert_not_awaited()
    redis.ping.assert_not_awaited()
    response = client.get("/health/ready")
    assert response.status_code == code
    assert response.json()["status"] == status
    assert response.json().get("dependency") == dependency
    assert conn.fetchval.await_args.args == ("SELECT 1",)
    scrape = client.get("/metrics")
    assert scrape.status_code == 200 and "http_requests_total" in scrape.text
    for path in ("/health/live", "/health/ready", "/metrics"):
        assert f'path="{path}"' not in scrape.text


def test_request_id_is_propagated_but_never_a_label(client, dependencies):
    _, conn, _ = dependencies
    response = client.post("/async_predict", json={"item_id": 3}, headers={"X-Request-ID": "test-span-1"})
    assert response.status_code == 202
    assert response.headers["X-Request-ID"] == conn.fetchval.await_args.args[-1] == "test-span-1"
    assert "test-span-1" not in client.get("/metrics").text
    generated = client.get("/health/live").headers["X-Request-ID"]
    assert generated and generated != "test-span-1"
