from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

import audit
import database
from main import app


@pytest.fixture(autouse=True)
def audit_log(tmp_path, monkeypatch):
    log = tmp_path / "logs" / "predictions.jsonl"
    monkeypatch.setattr(audit, "AUDIT_LOG", log)
    return log


@pytest.fixture
def client(monkeypatch):
    # Unit/API tests exercise the real lifespan without opening a database.
    pool = AsyncMock()
    monkeypatch.setattr(database, "create_pool", AsyncMock(return_value=pool))
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client
    pool.close.assert_awaited_once()
