from unittest.mock import Mock

import pytest

from main import app
from repositories.moderation import ModerationRepository
from routes.dependencies import get_moderation_repository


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
    [
        {},
        {"item_id": None},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": "1"},
        {"item_id": True},
        {"item_id": 1.0},
        {"item_id": 2_147_483_648},
        {"item_id": 1, "extra": 0},
    ],
)
@pytest.mark.parametrize("path", ["/async_predict", "/close"])
def test_invalid_item_id(client, moderation, body, path):
    response = client.post(path, json=body)
    assert response.status_code == 400
    moderation.create_task.assert_not_awaited()
    moderation.close_item.assert_not_awaited()


@pytest.mark.parametrize("closed,status_code", [(True, 204), (False, 404)])
def test_close(client, moderation, closed, status_code):
    moderation.close_item.return_value = closed
    response = client.post("/close", json={"item_id": 42})
    assert response.status_code == status_code
    moderation.close_item.assert_awaited_once_with(42)
    if closed:
        assert response.content == b""
    else:
        assert response.json() == {"detail": "Item not found"}


@pytest.mark.parametrize("task_id", ["-1", "0", "true", "1.0", "1.5", "2_147", "2147483648", "abc"])
def test_invalid_task_id(client, moderation, task_id):
    response = client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 400
    moderation.get_result.assert_not_awaited()
