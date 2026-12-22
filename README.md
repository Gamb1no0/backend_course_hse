# Сервис модерации объявлений

Итоговый проект курса «Основы backend-разработки» в ВШЭ. Сервис проверяет объявление сразу или через очередь. Подтверждённый продавец проходит проверку всегда, остальным нужна хотя бы одна фотография.

[Инструкция и API](moderation-service/README.md) · [Скринкаст, 1 мин 19 с](moderation-service/docs/demo.mp4) · [Сквозной trace_id](moderation-service/docs/trace.jsonl) · [SLO](moderation-service/SLO.md) · [Нагрузка](moderation-service/README.md#нагрузочное-тестирование)

## Запуск

Нужны Docker с Compose v2 и Git. Из корня этой ветки выполните команды ниже.

```bash
cd moderation-service
docker compose up -d --build --wait
docker compose exec -T api python -m scripts.demo
```

Сценарий создаст новое объявление, проверит ответы HTTP и кэш, прочитает событие из Kafka, дождётся решения воркера и закроет объявление. В конце он запросит метрики API, relay и воркера в Prometheus.

| Что проверить | Где посмотреть |
|---|---|
| Контракты API | [Swagger UI](http://127.0.0.1:8000/docs) |
| Сообщения и группа воркеров | [Redpanda Console](http://127.0.0.1:8080) |
| Метрики и алерт | [Prometheus](http://127.0.0.1:9090/targets) · [Срабатывание](moderation-service/docs/alert.png) |
| Дашборд | [Grafana](http://127.0.0.1:3000/d/moderation/moderation) · [Снимок под нагрузкой](moderation-service/docs/dashboard.png) |
| Проверки | [Тесты](moderation-service/tests) · [GitHub Actions](.github/workflows/moderation-tests.yml) |

Для остановки выполните `docker compose down` в каталоге сервиса. Данные в именованных томах сохранятся.

## Устройство проекта

```mermaid
flowchart LR
  Client[Клиент] --> API[FastAPI]
  API --> Repo[ModerationRepository]
  Repo --> Cache[(Redis)]
  Repo --> PG[(PostgreSQL)]
  PG -->|outbox| Relay
  Relay -->|trace_id| Kafka[Redpanda]
  Kafka --> Worker
  Worker -->|результат| PG
  Worker -->|ошибка| DLQ
  Prometheus --> API
  Prometheus --> Relay
  Prometheus --> Worker
  Grafana --> Prometheus
```

По итогам ревью SQL для создания задачи, чтения результата и закрытия объявления вынесен в [PostgresModerationStorage](moderation-service/clients/postgres/moderation.py). [PredictionCache](moderation-service/clients/redis/predictions.py) работает с Redis. [ModerationRepository](moderation-service/repositories/moderation.py) управляет кэшированием и инвалидацией. [Тесты репозитория](moderation-service/tests/unit/test_moderation_repository.py) подменяют оба хранилища независимо.

Самостоятельные [упражнения по asyncio, LRU и event loop](hw2/README.md) сохранены отдельно от приложения.
