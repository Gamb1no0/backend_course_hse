# Модерация объявлений

[Быстрый старт](#быстрый-старт) · [API](#api) · [Архитектура](#архитектура) · [Очередь](#очередь) · [Трассировка](#трассировка) · [Тесты](#тесты) · [Нагрузочное тестирование](#нагрузочное-тестирование) · [SLO](SLO.md)

**[Скринкаст, 1 мин 19 с](docs/demo.mp4)**. Запись терминала от 22.12 показывает запросы, попадание в Redis, реальное сообщение Kafka и результат воркера. С 00:55 показаны снимки Grafana и Prometheus с отдельного прогона 20.12. [Журнал показанной задачи](docs/trace.jsonl).

## Быстрый старт

Из корня репозитория перейдите в `moderation-service`. Все следующие команды выполняются в этом каталоге. Нужен Docker с Compose v2. Для первого запуска достаточно настроек по умолчанию. При необходимости скопируйте [.env.example](.env.example) в `.env` и измените параметры модели или кэша.

```bash
docker compose config --quiet
docker compose up -d --build --wait
docker compose ps -a
curl -fsS http://127.0.0.1:8000/health/ready
docker compose exec -T api python -m scripts.demo
```

[Compose](docker-compose.yml) запускает PostgreSQL 16, Redis 7.4, Redpanda и Console, Prometheus и Grafana. Одноразовый контейнер `init` выполняет [миграции](db/migrations) и проверяет [топики](scripts/create_topics.py). Состояние `Exited (0)` для него штатное. API, relay и воркер стартуют отдельными процессами после успешного `init`. Порты опубликованы на loopback хоста.

[Демонстрация](scripts/demo.py) создаёт свои тестовые данные, использует отдельный Kafka consumer без группы, читает только новые сообщения и сверяет UUID и заголовки события. Отказ любой проверки завершает команду с ошибкой. Для показа с паузами добавьте `--present`. Запускайте с настройками по умолчанию, без имитации отказов.

```bash
docker compose logs -f api relay worker
docker compose exec -T api python seed_demo.py
docker compose down
```

Логи следуют до Ctrl+C. Скрипт `seed_demo.py` создаёт два объявления и выводит их ID. Команду остановки выполняйте после проверки. PostgreSQL, Redpanda, Prometheus, аудит и ID для нагрузки хранятся в именованных томах. Redis работает в памяти.

### Запуск процессов вручную

Вариант для разработки на Linux или macOS с Python 3.12. Начинайте с остановленного стека, чтобы избежать конфликтов портов. В PowerShell используйте WSL. Для мониторинга всех процессов удобнее полный запуск выше, поскольку Prometheus в Compose обращается к сервисам по именам контейнеров.

```bash
python3 -m venv .venv
source .venv/bin/activate
sh scripts/install.sh
docker compose up -d --wait postgres redis redpanda redpanda-console
export DATABASE_URL=postgresql://postgres:postgres@127.0.0.1:5435/hw
sh scripts/bootstrap.sh
```

В трёх терминалах активируйте `.venv` и выполните по одной команде.

```bash
python -m uvicorn main:app --no-access-log
python -m workers.outbox_relay
python -m workers.moderation_worker
```

[Установщик](scripts/install.sh) использует `psycopg2-binary`, PyYAML и sqlparse. Чтобы pgmigrate не пытался собрать ещё один драйвер из исходников, он устанавливается отдельно с `--no-deps`. Системный `pg_config` не нужен. При нестандартном подключении задавайте переменные во всех терминалах. [Настройки](settings.py) используют следующие значения для хостовых процессов.

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `DATABASE_URL` | `postgresql://postgres:postgres@localhost:5435/hw` | PostgreSQL, пул до 10 соединений |
| `REDIS_URL` | `redis://127.0.0.1:6379/0` | Кэш |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Брокер |
| `KAFKA_GROUP_ID` | `moderation-worker` | Общая группа воркеров |
| `WORKER_METRICS_PORT`, `RELAY_METRICS_PORT` | 8001, 8002 | Метрики процессов |
| `DB_ACQUIRE_TIMEOUT_S` | 0,25 с | Ожидание соединения |
| `CACHE_TTL_SECONDS` | 300 с | Время жизни результата |
| `MODEL_DELAY_MIN_S`, `MODEL_DELAY_MAX_S` | 0,05 и 0,3 с | Равномерная задержка модели |
| `MODEL_FAILURE_RATE` | 0 | Доля искусственных ошибок от 0 до 1 |
| `MODEL_TIMEOUT_S` | 3 с | Дедлайн одного расчёта |
| `MODEL_MAX_CONCURRENCY` | 32 | Слоты модели на процесс API, 0 отключает лимит |
| `MODEL_QUEUE_TIMEOUT_S` | 0,05 с | Ожидание слота |

## API

[Swagger UI](http://127.0.0.1:8000/docs) · [OpenAPI](http://127.0.0.1:8000/openapi.json)

`POST /predict` принимает полное описание объявления. У подтверждённого продавца проверка всегда успешна. Остальным нужна хотя бы одна фотография. Результат `true` означает, что объявление прошло проверку. Поле `is_violation` в асинхронном ответе имеет обратный смысл.

```bash
curl -i http://127.0.0.1:8000/predict -H 'Content-Type: application/json' \
  -d '{"seller_id":42,"item_id":1,"is_verified_seller":false,"name":"Велосипед","description":"Городской","category":7,"images_qty":0}'
```

Ответ для этого примера равен `false`. Объявление не сохраняется. Все семь полей обязательны, типы строгие, `images_qty` неотрицателен. Для остальных POST-запросов нужен только `{"item_id":1}`. Используйте ID из `seed_demo.py`. Строки, дробные значения, boolean, лишние поля и ID вне диапазона 1…2147483647 отклоняются.

| Метод и путь | Успех | Действие |
|---|---|---|
| `POST /simple_predict` | 200, boolean | Берёт решение из Redis или вычисляет по данным PostgreSQL |
| `POST /async_predict` | 202, `{"task_id":2,"status":"pending"}` | Создаёт задачу и событие outbox |
| `GET /moderation_result/{task_id}` | 200 | Возвращает `task_id`, `status`, `is_violation`, `error_message` |
| `POST /close` | 204, пустое тело | Закрывает объявление, удаляет результаты из БД и Redis. Повторный вызов безопасен |
| `GET /health/live` | 200 | Проверяет доступность процесса |
| `GET /health/ready` | 200 или 503 | Проверяет PostgreSQL и Redis |
| `GET /metrics` | 200 | Отдаёт метрики Prometheus |

При `pending` решение и ошибка равны `null`. При `completed` заполнен boolean `is_violation`. При `failed` заполнен `error_message`. Невалидный запрос даёт 400, неизвестная задача или недоступное объявление дают 404. При сбое модели, таймауте или недоступной БД возвращается 503. Неожиданная ошибка даёт 500 без внутренних подробностей.

## Архитектура

- [routes](routes) задаёт HTTP-контракты и собирает зависимости. [services](services) содержит правило модерации, сценарии обработки, ограничение параллельности и аудит.
- [models](models) описывает входные данные, состояния задачи и формат Kafka-события. Репозитории [продавцов](repositories/users.py) и [объявлений](repositories/advertisements.py) используют параметризованные запросы. [Один JOIN](clients/postgres/features.py) получает признаки из `advertisements` и `users`. Миграция V005 переименовывает прежнюю таблицу `items` с сохранением данных.
- [ModerationRepository](repositories/moderation.py) отвечает за политику кэширования. [PostgresModerationStorage](clients/postgres/moderation.py) выполняет SQL и управляет транзакциями. [PredictionCache](clients/redis/predictions.py) сериализует результаты и выполняет GET, SET с TTL и DEL. [Клиент Kafka](clients/kafka/broker.py) создаёт producer и consumer.
- [workers](workers) публикует и обрабатывает события, [jobs](jobs) содержит задачи для cron. [observability](observability) содержит метрики, логирование, настройки мониторинга и дашборд.

### Кэш и отказы

Репозиторий сначала запрашивает Redis, включая сохранённый `false`. При промахе читает признаки и освобождает соединение до запуска модели. Перед записью в кэш он повторно проверяет открытое объявление под блокировкой. Для задач кэшируются только конечные состояния. Пять минут покрывают повторные просмотры и ограничивают срок жизни редко запрашиваемых ключей.

Единственное изменение объявления через API — закрытие. Хранилище выставляет `is_closed` и удаляет строки `moderation_results`. До коммита репозиторий удаляет ключ объявления и ключи удалённых задач. Конкурентный расчёт не вернёт устаревшие данные в кэш. После закрытия повторные предсказания и чтение удалённых результатов возвращают 404.

При сбое Redis чтение переходит на БД. Ошибка записи в кэш не теряет результат. Таймауты подключения и операции Redis равны 150 мс, автоматические повторы отключены. Если DEL не удался, API меняет префикс ключей. Это решение рассчитано на один процесс API. Несколько реплик потребуют совместной инвалидации. Изменения напрямую через SQL не отслеживаются.

При недоступности PostgreSQL готовность возвращает 503, при отказе только Redis — 200 с `{"status":"degraded","dependency":"redis"}`. Проверить можно командами ниже.

```bash
docker compose stop redis
curl -i http://127.0.0.1:8000/health/ready
docker compose start redis
```

Для холодных запросов `asyncio.Semaphore` ограничивает число расчётов. После исчерпания времени ожидания слота API возвращает 503 с `Retry-After: 1`. Попадания в кэш не занимают слотов. `BackgroundTasks` после успешного ответа на `/predict` или `/simple_predict` пишет результат и trace_id в `logs/predictions.jsonl`. При аварийном завершении процесса до записи строка аудита может потеряться.

## Очередь

Задача и outbox фиксируются в PostgreSQL одним SQL-выражением. Relay выбирает строки через `FOR UPDATE SKIP LOCKED` и отмечает их опубликованными после подтверждения Kafka. Ключ сообщения равен `item_id`. При недоступном брокере задача остаётся в базе до восстановления связи.

Воркер читает `moderation.requests` с ручным подтверждением offset. Уникальный `event_id` в `processed_events` и результат фиксируются в одной транзакции. Повторная доставка безопасна. Для временных ошибок есть три попытки с паузами 0,5 и 1 с плюс случайная добавка до 0,25 с. Постоянные ошибки и исчерпанные повторы попадают в `moderation.requests.dlq`. Невалидное событие не может перевести чужую задачу в `failed`. До подтверждения DLQ и коммита БД offset не сдвигается. При аварии между публикацией и коммитом возможна повторная доставка события в Kafka.

Основной топик имеет три партиции, DLQ одну. Для демонстрации общей группы запустите в двух дополнительных терминалах по одному `docker compose run --rm --no-deps worker`. Порты разовых контейнеров не публикуются. Проверьте раздел Consumer Groups в [Console](http://127.0.0.1:8080). [Пример распределения партиций](docs/moderation-consumer-groups.png). В одной партиции сообщения обрабатываются последовательно. По SIGTERM/SIGINT воркер завершает текущее сообщение, подтверждает сохранённый результат и закрывает клиентов.

## Трассировка

В [записи запуска](docs/trace.jsonl) запрос `POST /async_predict` с `{"item_id":81003}` и `X-Request-ID: final-2f37a293fe1e` получил 202 и `task_id=2`. API сохранил этот идентификатор в `outbox.trace_id`. Relay опубликовал событие `e0c1d7b5-ee26-4300-8810-ea709bdae226` с заголовком `trace_id`. Воркер получил offset 1 в партиции 0 и записал `completed` с `is_violation=true`. Контекст запроса хранится в `ContextVar`. При отсутствии валидного заголовка создаётся новый ID. В метрики он не попадает.

Повторите пример со своим `item_id` и подставьте полученный `task_id` в GET. Для нового запуска выберите уникальное значение `TRACE`.

```bash
docker compose exec -T api python seed_demo.py
ITEM=1
TRACE="demo-$(date +%s)"
curl -i http://127.0.0.1:8000/async_predict -H 'Content-Type: application/json' \
  -H "X-Request-ID: $TRACE" -d "{\"item_id\":$ITEM}"
docker compose logs --no-log-prefix api relay worker | grep -F "$TRACE"
curl -i http://127.0.0.1:8000/moderation_result/1
```

## Cron и аудит

```bash
docker compose exec -T api python -m jobs.moderation_monitor
docker compose exec -T api tail -n 3 logs/moderation_monitor.log
docker compose exec -T api tail -n 3 logs/predictions.jsonl
docker compose exec -T api python -m jobs.outbox_cleanup
```

Для периодического запуска создайте `mkdir -p logs` на хосте, укажите абсолютный путь в [jobs/crontab.example](jobs/crontab.example) и добавьте строки через `crontab -e`. Раз в пять минут монитор считает ожидающие задачи, неопубликованные события, их возраст и ошибки за час. При ожидании задачи более 600 с выставляет `alert=true`. Параллельный запуск блокируется через `flock`.

В 03:00 очистка удаляет опубликованные события старше 24 ч и обработанные UUID старше семи суток. Два удаления выполняются в одной транзакции. `pg_try_advisory_lock` не допускает одновременного запуска очистки на разных хостах с одной БД.

## Тесты

В локальном окружении из раздела ручного запуска выполните следующие команды. Для первой PostgreSQL, Kafka и Redis не требуются.

```bash
pytest -m "not integration"
docker compose up -d --wait postgres redis
pytest -m integration
pytest -m integration
```

На полноценном стенде можно обойтись без установки Python на хосте.

```bash
docker compose exec -T api pytest -q -m "not integration"
docker compose exec -T api pytest -q -m integration
docker compose exec -T -w /etc/prometheus prometheus promtool test rules tests.yml
```

[Unit-тесты](tests/unit) подменяют хранилища и Kafka. [Интеграционные тесты](tests/integration) отмечены `pytest.mark.integration` и используют реальные PostgreSQL и Redis. Тестовая схема со случайным именем создаётся на сессию, миграции применяются дважды. Тесты откатывают изменения или удаляют собственные данные. Для Redis создаются отдельные префиксы. Адреса задаются через `TEST_DATABASE_URL` и `TEST_REDIS_URL`. Для тестовой БД необходимы права создания схем. Отдельная сквозная проверка `python -m scripts.demo` требует работающего брокера и Prometheus.

## Нагрузочное тестирование

На работающем стенде [генератор](scripts/seed.py) создаёт продавца и объявления с новыми ID. [Сценарий k6](load/k6.js) использует открытую модель `constant-arrival-rate`, случайный ID на каждом запросе и один POST на итерацию. Для холодного старта перед каждой ступенью создаётся новый набор ID. Для тёплого запуска набор повторяется без перезапуска API и Redis.

```bash
docker compose exec -T api python -m scripts.seed --count 20000
docker compose run --rm k6 run -e RATE=80 -e DURATION=30s /scripts/k6.js
```

Повторите обе команды с RATE 160, 240 и 400. Для сравнения кэшей создайте 1000 объявлений, затем запустите команду k6 дважды с RATE 80. Код выхода 99 означает нарушение порогов. Проверяются ответы 200 с boolean, доступность, доля ответов до 350 мс и отсутствие пропущенных итераций.

### Результаты 22.12.2026

Один Uvicorn, macOS arm64, Python 3.11, PostgreSQL 16.2, Redis 7.4.7, k6 0.54.0. Сервис запущен локально, для фоновой цепочки использован Apache Kafka 3.9.1. В Compose предусмотрена Redpanda. Модель ждёт 50–300 мс, искусственные ошибки отключены, семафор на 32 места. Каждый прогон длился 30 с. Перцентили учитывают все HTTP-ответы. Доля попаданий рассчитана по разностям счётчиков hit и miss до и после прогона. Нажмите на название прогона для исходных данных.

| Прогон | RPS | p50, мс | p95, мс | p99, мс | Ошибки | Попадания |
|---|---:|---:|---:|---:|---:|---:|
| [80](docs/load/rate80.json) | 79,32 | 168,70 | 290,46 | 301,65 | 0% | 5,96% |
| [160](docs/load/rate160.json) | 158,70 | 164,38 | 288,65 | 299,61 | 0% | 11,44% |
| [240](docs/load/rate240.json) | 237,73 | 171,95 | 321,95 | 339,34 | 10,93% | 13,29% |
| [400](docs/load/rate400.json) | 395,71 | 51,90 | 320,42 | 342,88 | 40,93% | 13,99% |
| [Холодный, 1000 ID](docs/load/cold.json) | 79,76 | 2,04 | 274,13 | 298,47 | 0% | 61,25% |
| [Тёплый, те же ID](docs/load/warm.json) | 80,03 | 1,79 | 3,04 | 208,05 | 0% | 96,50% |

**Последняя ступень без ошибок дала 158,70 RPS.** На 237,73 RPS семафор отклонил 787 из 7200 запросов. На 395,71 RPS он отклонил 4912 из 12001. Число отказов модели совпало с числом HTTP-ошибок на каждой ступени. Таймаутов пула, ошибок кэша и пропущенных итераций не было. При средней задержке 175 мс 32 слота дают около 183 расчётов/с. На третьей ступени после вычета попаданий требуется около 206 расчётов/с. Быстрые отказы объясняют падение медианы на последней ступени. При тёплом кэше доля попаданий превысила 95%, поэтому p95 сократился с 274 до 3 мс.

## Мониторинг и алерты

1. В [Prometheus Targets](http://127.0.0.1:9090/targets) проверьте `up` для `api`, `worker` и `relay`. Сбор выполняется раз в 5 секунд. [Конфигурация](observability/prometheus/prometheus.yml) исключает необходимость ручной настройки.
2. Откройте [Grafana](http://127.0.0.1:3000/d/moderation/moderation). [Дашборд](observability/grafana/provisioning/dashboards/json/moderation.json) показывает RPS, ошибки, задержки, очередь, повторы, DLQ, кэш, пул БД и показатели модели. После начала нагрузки подождите несколько интервалов сбора.
3. В [SLO.md](SLO.md) описаны SLI, бюджет ошибок и цели за 30 суток. [Правило](observability/prometheus/alerts.yml) переходит в firing, если доля 5xx превышает 7,2% одновременно за 1 ч и 5 мин на протяжении 30 с. [Тесты правила](observability/prometheus/tests.yml) проверяют переход и отсутствие ложной тревоги.

Для воспроизведения отказа на отдельном свежем стенде выполните команды ниже. После проверки верните стандартный профиль. На стенде с накопленной историей время срабатывания зависит от предыдущего трафика.

```bash
MODEL_FAILURE_RATE=0.2 docker compose up -d --no-deps --force-recreate api
docker compose exec -T api python -m scripts.seed --count 20000
docker compose run --rm k6 run -e RATE=80 -e DURATION=70s /scripts/k6.js
docker compose up -d --no-deps --force-recreate api
```

### Снимки стенда от 20.12.2026

Снимки относятся к [отдельному прогону в GitHub Actions](https://github.com/Gamb1no0/backend_course_hse/actions/runs/50644078899). В [сводке](docs/summary.json) сохранены результаты этого прогона. При RATE 400 лимит 32 дал 40,47% отказов. В контрольном запуске без лимита пик достиг 63 одновременных расчётов и ошибок не было. При имитации ошибок модели с вероятностью 20% получено 997 ошибок за 5600 запросов, алерт сработал.

![Grafana при 400 запросах в секунду](docs/dashboard.png)

![Сработавший SimplePredictErrorBudgetBurn](docs/alert.png)
