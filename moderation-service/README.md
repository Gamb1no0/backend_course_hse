# Модерация объявлений

FastAPI-сервис с PostgreSQL 16. `POST /predict` принимает все признаки объявления,
а `POST /simple_predict` — только его идентификатор и читает признаки из базы.
Оба обработчика возвращают JSON boolean: **`true` — объявление прошло модерацию,
`false` — не прошло**. Смысл ответа и правило сохранены из предыдущего ДЗ:
подтверждённый продавец проходит проверку всегда, неподтверждённый — при наличии
хотя бы одной фотографии.

## Установка и запуск

Нужны Python 3.12 и Docker с Compose. Все команды ниже выполняются из
`moderation-service`.

Windows / PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
docker compose up -d --wait
pgmigrate -d db -t latest migrate
python -m uvicorn main:app --reload
```

Linux / macOS:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
docker compose up -d --wait
pgmigrate -d db -t latest migrate
python -m uvicorn main:app --reload
```

Документация: http://127.0.0.1:8000/docs. Остановка сервера: Ctrl+C.
`docker compose down` останавливает БД; данные остаются в томе `pg_data`.
Миграция отслеживается `pgmigrate`, поэтому повторный запуск команды безопасен.

По умолчанию приложение подключается к
`postgresql://postgres:postgres@localhost:5435/hw`. Это локальные учебные настройки
из задания. Пул `asyncpg` создаётся при запуске приложения и закрывается при
остановке. БД должна быть запущена до сервиса.

Другой адрес задаётся через `DATABASE_URL`. Например, в PowerShell:

```powershell
$env:DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"
pgmigrate -d db -c $env:DATABASE_URL -t latest migrate
```

В bash: `export DATABASE_URL='postgresql://postgres:postgres@localhost:5435/hw'`,
затем `pgmigrate -d db -c "$DATABASE_URL" -t latest migrate`.
Без `-c` мигратор читает подключение из `db/migrations.yml`.

## Схема базы и репозитории

- `users`: `id`, `first_name`, `last_name`, `is_verified`, `violations_qty`.
- `items`: `id`, `seller_id`, `name`, `description`, `category`, `images_qty`.

Идентификаторы — автоматически генерируемые `INTEGER` primary key.
`items.seller_id` — внешний ключ на `users.id`: у пользователя может быть несколько
объявлений, объявление без существующего продавца создать нельзя. Все поля
`NOT NULL`; количество нарушений и фотографий не может быть отрицательным.
Категория хранится целым числом, как в существующем `/predict`.

`UsersRepository` и `ItemsRepository` в `repository.py` предоставляют асинхронные
методы `create` и `get_by_id`. `ItemsRepository.get_prediction_data` получает
объявление и продавца **одним параметризованным запросом с `JOIN`**. Данные
передаются прежней функции `service.predict`. `violations_qty` сохраняется в БД,
но в прежнее правило модерации не входит. Значения SQL передаются отдельно от
текста запросов через `$1`, `$2` и т. д.

Пример создания тестовых записей через репозитории:

```bash
python seed_demo.py
```

Скрипт добавляет неподтверждённого продавца и два объявления — без фотографии и с
одной фотографией — и выводит их идентификаторы с ожидаемыми ответами. Каждый
запуск добавляет новые демонстрационные записи.

## API

`POST /simple_predict`, `Content-Type: application/json`:

```json
{"item_id": 1}
```

Используйте идентификатор, напечатанный `seed_demo.py`. В PowerShell:

```powershell
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/simple_predict `
  -ContentType application/json -Body '{"item_id": 1}'
```

В bash:

```bash
curl -X POST http://127.0.0.1:8000/simple_predict \
  -H 'Content-Type: application/json' -d '{"item_id": 1}'
```

`item_id` — обязательное целое JSON-число от 1 до 2147483647 (диапазон ключа в БД).
Строки, boolean, дробные числа, `null`, отсутствующее поле и дополнительные поля
отклоняются. Данные объявления клиенту передавать не нужно.

Существующий `POST /predict` продолжает принимать прежний формат:

```json
{
  "seller_id": 42,
  "is_verified_seller": false,
  "item_id": 1001,
  "name": "Велосипед",
  "description": "Продам городской велосипед",
  "category": 7,
  "images_qty": 0
}
```

Для этого примера ответ — `200` с телом `false`. Все семь полей обязательны,
типизация строгая, `images_qty >= 0`; дополнительные поля игнорируются, как в
предыдущем ДЗ. `/predict` не сохраняет объявление в БД.

| Статус | Тело ответа | Ситуация |
|---|---|---|
| 200 | `true` или `false` | Проверка выполнена |
| 400 | `{"detail":"Invalid request data"}` | Неверные входные данные / JSON |
| 404 | `{"detail":"Item not found"}` | Объявление для `/simple_predict` отсутствует |
| 500 | `{"detail":"Internal server error"}` | Неожиданный сбой БД или бизнес-логики |

Подробности непредвиденных ошибок записываются в журнал, клиент получает общее
сообщение. Сбой БД не превращается в отрицательный результат модерации.

## Тесты

При запущенном PostgreSQL из Compose, в активированном окружении:

```bash
python -m pytest -q
python -m pytest -q -m integration
```

Вторая команда повторно запускает интеграционные тесты для проверки повторяемости.
Только unit/API-тесты, без работающей БД:

```bash
python -m pytest -q -m "not integration"
```

Интеграционные фикстуры создают временную схему `moderation_test_<uuid>`, дважды
запускают миграции, откатывают транзакцию после каждого теста и удаляют временную
схему в конце сессии. Рабочие таблицы не затрагиваются. Для этого нужны права
создания схем в тестовой БД (у пользователя `postgres` они есть). `TEST_DATABASE_URL` позволяет
переопределить подключение для тестов; по умолчанию используется адрес из Compose.
При недоступной БД интеграционные тесты завершаются ошибкой, а не пропускаются.

Проверяются оба результата модерации, все комбинации подтверждения и фотографий,
совпадение ответов двух обработчиков, неверные и граничные `item_id`, отсутствие
объявления, ответы 500, создание и чтение записей, внешний ключ, SQL-ограничения,
выбор правильного продавца одним `JOIN`, а также запуск и закрытие реального пула.
Данные готовятся фикстурами, в том числе с кириллицей и апострофами.

GitHub Actions запускает тесты с PostgreSQL 16 и повторяет интеграционные проверки.

## Основные файлы

- `main.py` — обработчики и HTTP-ошибки.
- `schemas.py` — модели запросов, пользователей и объявлений.
- `service.py` — логика модерации.
- `repository.py` — SQL-запросы и сохранённое правило числа фотографий.
- `database.py` — конфигурация подключения, пул и зависимость FastAPI.
- `db/migrations/V001__create_users_and_items.sql` — схема БД.
- `docker-compose.yml` — PostgreSQL 16 с healthcheck и постоянным томом.
- `test_main.py`, `tests/` — unit/API- и интеграционные тесты.
