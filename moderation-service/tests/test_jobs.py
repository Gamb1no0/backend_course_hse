import json
from unittest.mock import AsyncMock, Mock

import pytest

from jobs import moderation_monitor as monitor
from jobs import moderation_worker as worker


@pytest.mark.parametrize("attempt,exponential", [(0, 0.5), (1, 1.0), (2, 2.0), (4, 8.0), (10, 8.0)])
@pytest.mark.parametrize("jitter", [0.0, 0.125, 0.25])
def test_backoff(monkeypatch, attempt, exponential, jitter):
    uniform = Mock(return_value=jitter)
    monkeypatch.setattr(worker.random, "uniform", uniform)
    assert worker.backoff_delay(attempt) == exponential + jitter
    uniform.assert_called_once_with(0, worker.BACKOFF_JITTER)


@pytest.fixture
def monitor_files(monkeypatch, tmp_path):
    pytest.importorskip("fcntl")
    lock, log = tmp_path / "monitor.lock", tmp_path / "monitor.log"
    monkeypatch.setattr(monitor, "LOCK_FILE", lock)
    monkeypatch.setattr(monitor, "MONITOR_LOG", log)
    return lock, log


async def test_monitor_logs_database_failure(monkeypatch, monitor_files):
    monkeypatch.setattr(monitor, "create_pool", AsyncMock(side_effect=ConnectionRefusedError("offline")))
    await monitor.run()
    _, log = monitor_files
    entry = json.loads(log.read_text())
    assert entry["timestamp"]
    assert entry["ok"] is False
    assert entry["error"] == "offline"


async def test_monitor_skips_overlapping_run(monkeypatch, monitor_files):
    import fcntl

    collect = AsyncMock()
    monkeypatch.setattr(monitor, "collect_metrics", collect)
    lock_path, log = monitor_files
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        await monitor.run()
    collect.assert_not_awaited()
    assert not log.exists()
