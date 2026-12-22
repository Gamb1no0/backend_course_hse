from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient
from redis.asyncio import Redis

from main import app
from routes import dependencies as database
from services import audit
from services import model as service


@pytest.fixture(autouse=True)
def audit_log(tmp_path, monkeypatch):
    log = tmp_path / "logs" / "predictions.jsonl"
    monkeypatch.setattr(audit, "AUDIT_LOG", log)
    return log


@pytest.fixture(autouse=True)
def model_sleep(monkeypatch):
    sleeper = AsyncMock()
    monkeypatch.setattr(service, "sleep", sleeper)
    return sleeper


@pytest.fixture
def client(monkeypatch):
    # Unit/API tests exercise the lifespan with in-memory mocks for the clients.
    pool = AsyncMock()
    redis = AsyncMock(spec=Redis)
    monkeypatch.setattr(database, "create_pool", AsyncMock(return_value=pool))
    monkeypatch.setattr(database, "create_redis", Mock(return_value=redis))
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client
    redis.__aexit__.assert_awaited_once()
    pool.close.assert_awaited_once()
