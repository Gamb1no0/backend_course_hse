"""End-to-end check on a running stand. Never consumes the worker group's offsets."""

import argparse
import asyncio
import json
import os
from time import perf_counter
from uuid import uuid4

import httpx
from aiokafka import AIOKafkaConsumer, TopicPartition
from prometheus_client.parser import text_string_to_metric_families

from clients.kafka.broker import bootstrap_servers
from clients.postgres.pool import create_pool
from models.events import REQUESTS_TOPIC
from models.schemas import ItemCreate, UserCreate
from repositories.advertisements import ItemsRepository
from repositories.users import UsersRepository
from scripts.create_topics import TOPICS


class Terminal:
    def __init__(self, present: bool):
        self.present = present
        self.step = 0

    async def page(self, title):
        if self.present and self.step:
            await asyncio.sleep(5)
        self.step += 1
        print(("\033[2J\033[H" if self.present else "\n") + f"{self.step:02d}  {title}", flush=True)

    async def line(self, message):
        if self.present:
            await asyncio.sleep(0.52)
        print(message, flush=True)


async def cache_counts(client):
    response = await client.get("/metrics")
    response.raise_for_status()
    return {
        s.labels["result"]: int(s.value)
        for family in text_string_to_metric_families(response.text)
        for s in family.samples
        if s.name == "cache_requests_total"
    }


async def observe_prometheus(client, ui):
    url = os.getenv("PROMETHEUS_URL", "http://127.0.0.1:9090") + "/api/v1/query"
    for query in [
        "up",
        'moderation_messages_total{job="worker",status="completed"}',
        'outbox_unpublished{job="relay"}',
        'cache_requests_total{job="api",result="hit"}',
    ]:
        async with asyncio.timeout(45):
            while True:
                response = await client.get(url, params={"query": query})
                response.raise_for_status()
                series = response.json()["data"]["result"]
                values = {row["metric"]["job"]: float(row["value"][1]) for row in series}
                if query == "up":
                    if all(values.get(job) == 1 for job in ("api", "worker", "relay")):
                        break
                elif values and (query.startswith("outbox") or sum(values.values()) > 0):
                    break
                await asyncio.sleep(1)
        if query == "up":
            await ui.line("up     " + "     ".join(f"{job} = {values[job]:g}" for job in sorted(values)))
        else:
            await ui.line(f"{query}  =  {sum(values.values()):g}")


async def demonstrate(pool, client, reader, ui):
    await ui.page("FastAPI  /  Проверка объявления")
    health = await client.get("/health/ready")
    await ui.line(f"GET /health/ready   →   {health.status_code}  {health.text}")
    assert health.json()["status"] == "ok"
    seller = await UsersRepository(pool).create(UserCreate(first_name="Demo", last_name="Seller"))
    item = await ItemsRepository(pool).create(
        ItemCreate(
            seller_id=seller.id,
            name="Велосипед",
            description="Городской велосипед",
            category=7,
            images_qty=0,
        )
    )
    body = {"item_id": item.id}
    features = await ItemsRepository(pool).get_prediction_data(item.id)
    await ui.line(f"PostgreSQL   item_id = {item.id}    {item.name}    фото = {item.images_qty}")
    await ui.line("Продавец не подтверждён. Без фото объявление отклоняется.")
    prediction = await client.post("/predict", json=features.model_dump())
    await ui.line(f"POST /predict   →   {prediction.status_code}  {prediction.text}")
    assert prediction.json() is False

    await ui.page("Redis  /  Два запроса к одному объявлению")
    counts = await cache_counts(client)
    await ui.line(f"POST /simple_predict   {json.dumps(body)}")
    for number in (1, 2):
        t = perf_counter()
        response = await client.post("/simple_predict", json=body)
        ms = 1000 * (perf_counter() - t)
        after = await cache_counts(client)
        await ui.line(f"{number}    HTTP {response.status_code}  {response.text}     {ms:.2f} мс")
        await ui.line(
            f"     /metrics    miss +{after['miss'] - counts['miss']}    hit +{after['hit'] - counts['hit']}"
        )
        assert response.json() is False
        assert after["miss" if number == 1 else "hit"] > counts["miss" if number == 1 else "hit"]
        counts = after
    await ui.line("Второй ответ получен из кэша.")

    await ui.page("PostgreSQL  /  Задача и событие outbox")
    partitions = [TopicPartition(REQUESTS_TOPIC, i) for i in range(TOPICS[REQUESTS_TOPIC])]
    reader.assign(partitions)
    offsets = await reader.end_offsets(partitions)
    for partition, offset in offsets.items():
        reader.seek(partition, offset)
    trace = "final-" + uuid4().hex[:12]
    await ui.line("X-Request-ID   " + trace)
    await ui.line(f"POST /async_predict   {json.dumps(body)}")
    response = await client.post("/async_predict", json=body, headers={"X-Request-ID": trace})
    await ui.line(f"HTTP {response.status_code}   {response.text}")
    assert response.status_code == 202 and response.headers["X-Request-ID"] == trace
    task = response.json()["task_id"]
    row = await pool.fetchrow("SELECT event_id, trace_id FROM outbox WHERE trace_id=$1", trace)
    await ui.line(f"outbox.event_id   {row['event_id']}")
    await ui.line(f"outbox.trace_id   {row['trace_id']}")

    await ui.page("Kafka  /  Сообщение от relay")
    async with asyncio.timeout(35):
        while True:
            msg = await reader.getone()
            if dict(msg.headers).get("trace_id") == trace.encode():
                break
    event = json.loads(msg.value)
    await ui.line(f"topic   {msg.topic}     partition = {msg.partition}     offset = {msg.offset}")
    await ui.line(
        f"key     {msg.key.decode()}     task_id = {event['task_id']}     item_id = {event['item_id']}"
    )
    await ui.line("event_id     " + event["event_id"])
    await ui.line("trace_id     " + dict(msg.headers)["trace_id"].decode())
    assert event["event_id"] == str(row["event_id"]) and event["task_id"] == task
    await ui.line("Заголовок Kafka совпадает с X-Request-ID запроса.")

    await ui.page("Воркер  /  Результат модерации")
    path = f"/moderation_result/{task}"
    async with asyncio.timeout(45):
        while True:
            result = await client.get(path)
            result.raise_for_status()
            if result.json()["status"] != "pending":
                break
            await asyncio.sleep(0.25)
    processed = await pool.fetchval(
        "SELECT processed_at FROM processed_events WHERE event_id=$1", row["event_id"]
    )
    assert processed and result.json()["status"] == "completed" and result.json()["is_violation"] is True
    await ui.line(f"processed_events   {row['event_id']}")
    await ui.line(f"processed_at       {processed.isoformat()}")
    await ui.line(f"GET {path}   →   HTTP {result.status_code}")
    await ui.line(f"status = {result.json()['status']}     is_violation = true")
    await ui.line("Воркер подтвердил нарушение. Решение совпало с /predict.")

    await ui.page("Инвалидация  /  Закрытие объявления")
    for method, route, code in [
        ("POST", "/close", 204),
        ("POST", "/simple_predict", 404),
        ("GET", path, 404),
    ]:
        response = await client.request(method, route, json=body if method == "POST" else None)
        await ui.line(f"{method} {route}   →   {response.status_code}  {response.text}")
        assert response.status_code == code
    await ui.line("После закрытия оба ранее закэшированных результата недоступны.")

    await ui.page("Prometheus  /  Метрики трёх процессов")
    await observe_prometheus(client, ui)
    await ui.line("Все проверки пройдены.")
    if ui.present:
        await asyncio.sleep(6)


async def run(present):
    reader = AIOKafkaConsumer(bootstrap_servers=bootstrap_servers(), group_id=None, enable_auto_commit=False)
    async with (
        reader,
        await create_pool() as pool,
        httpx.AsyncClient(
            base_url=os.getenv("BASE_URL", "http://127.0.0.1:8000"), timeout=10, trust_env=False
        ) as client,
    ):
        await demonstrate(pool, client, reader, Terminal(present))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--present", action="store_true", help="Pause between terminal screens")
    asyncio.run(run(parser.parse_args().present))
