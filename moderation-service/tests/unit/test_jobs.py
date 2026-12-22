import asyncio
import json
import signal
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from aiokafka import TopicPartition

from jobs import moderation_monitor as monitor
from models.events import REQUESTS_TOPIC, ModerationEvent
from workers import moderation_worker as worker


@pytest.mark.parametrize("attempt,exponential", [(0, 0.5), (1, 1.0), (2, 2.0), (4, 8.0), (10, 8.0)])
@pytest.mark.parametrize("jitter", [0.0, 0.125, 0.25])
def test_backoff(monkeypatch, attempt, exponential, jitter):
    uniform = Mock(return_value=jitter)
    monkeypatch.setattr(worker.random, "uniform", uniform)
    assert worker.backoff_delay(attempt) == exponential + jitter
    uniform.assert_called_once_with(0, worker.BACKOFF_JITTER)


@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM])
@pytest.mark.parametrize("during_prediction", [False, True])
async def test_worker_shutdown(monkeypatch, signum, during_prediction):
    loop = asyncio.get_running_loop()
    callbacks = {}
    monkeypatch.setattr(loop, "add_signal_handler", callbacks.__setitem__)
    monkeypatch.setattr(loop, "remove_signal_handler", callbacks.pop)
    steps = []

    partition = TopicPartition(REQUESTS_TOPIC, 2)
    event = ModerationEvent(event_id=uuid4(), task_id=1, item_id=2, created_at=datetime.now(timezone.utc))
    message = SimpleNamespace(
        topic=partition.topic,
        partition=partition.partition,
        offset=8,
        value=event.model_dump_json().encode(),
    )

    async def getmany(**_):
        if not during_prediction:
            callbacks[signum]()
        return {partition: [message]}

    async def predict(*_):
        steps.append("start prediction")
        callbacks[signum]()
        await asyncio.sleep(0)
        steps.append("finish prediction")
        return None, 1

    async def commit(offsets):
        assert offsets == {partition: 9}
        steps.append("commit")

    async def close_consumer():
        steps.append("close consumer")

    async def close_producer():
        steps.append("close producer")

    async def close_pool():
        steps.append("close pool")

    consumer = SimpleNamespace(
        start=AsyncMock(),
        stop=close_consumer,
        getmany=AsyncMock(side_effect=getmany),
        commit=commit,
    )
    producer = SimpleNamespace(start=AsyncMock(), stop=close_producer)
    pool = SimpleNamespace(close=close_pool)
    monkeypatch.setattr(worker, "create_consumer", Mock(return_value=consumer))
    monkeypatch.setattr(worker, "create_producer", Mock(return_value=producer))
    monkeypatch.setattr(worker, "create_pool", AsyncMock(return_value=pool))
    monkeypatch.setattr(worker, "handle_with_retry", predict)

    await worker.main()

    consumer.getmany.assert_awaited_once_with(timeout_ms=500, max_records=1)
    expected = ["start prediction", "finish prediction", "commit"] if during_prediction else []
    assert steps == expected + ["close consumer", "close producer", "close pool"]
    assert callbacks == {}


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
