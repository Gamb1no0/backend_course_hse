from unittest.mock import Mock

import pytest

from database import get_moderation_repository
from main import app
from moderation import ModerationRepository


@pytest.fixture
def moderation():
    repository = Mock(spec=ModerationRepository)
    app.dependency_overrides[get_moderation_repository] = lambda: repository
    try:
        yield repository
    finally:
        app.dependency_overrides.pop(get_moderation_repository)


@pytest.mark.parametrize(
    "body",
    [{}, {"item_id": None}, {"item_id": 0}, {"item_id": -1}, {"item_id": "1"},
     {"item_id": True}, {"item_id": 1.0}, {"item_id": 2_147_483_648}, {"item_id": 1, "extra": 0}],
)
def test_invalid_item_id(client, moderation, body):
    response = client.post("/async_predict", json=body)
    assert response.status_code == 400
    moderation.create_task.assert_not_awaited()


@pytest.mark.parametrize("task_id", ["-1", "0", "true", "1.0", "1.5", "2_147", "2147483648", "abc"])
def test_invalid_task_id(client, moderation, task_id):
    response = client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 400
    moderation.get_result.assert_not_awaited()
