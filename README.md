# Payment Processing Service

Асинхронный микросервис для обработки платежей. Принимает запросы на оплату через REST API, обрабатывает через эмулированный платежный шлюз и уведомляет клиента о результате через webhook.

## Стек технологий

- **FastAPI** + **Pydantic v2** -- REST API с автоматической валидацией
- **SQLAlchemy 2.0** (async) + **PostgreSQL 16** -- хранение платежей, outbox pattern
- **FastStream** + **RabbitMQ 3.13** -- асинхронная обработка через брокер сообщений
- **Alembic** -- миграции базы данных (async)
- **httpx** -- отправка webhook-уведомлений
- **Docker Compose** -- оркестрация всех сервисов

## Архитектура

API принимает запрос на создание платежа и в одной транзакции записывает платёж и событие в outbox-таблицу (гарантия атомарности). Consumer-сервис периодически опрашивает outbox и публикует события в RabbitMQ. Подписчик обрабатывает платёж через эмулированный шлюз (90% успех, 10% отказ), обновляет статус в БД и отправляет webhook-уведомление. При повторной отправке с тем же `Idempotency-Key` возвращается существующий платёж без дублирования.

### Сервисы

| Сервис | Описание | Порт |
|--------|----------|------|
| `api` | REST API (FastAPI) | 8000 |
| `consumer` | Обработка платежей, relay outbox, отправка webhook (FastStream) | -- |
| `postgres` | База данных (PostgreSQL 16) | 5432 |
| `rabbitmq` | Брокер сообщений (RabbitMQ 3.13, management UI) | 5672, 15672 |

## Быстрый старт

```bash
git clone https://github.com/Howksss/payment-processing-service.git
cd payment-processing-service
cp .env.example .env
docker compose up --build
```

> Первый запуск может занять 1-2 минуты: сборка образов, инициализация БД, применение миграций.

После запуска:
- API доступен на `http://localhost:8000`
- Документация OpenAPI: `http://localhost:8000/docs`
- RabbitMQ Management UI: `http://localhost:15672` (guest / guest)

## Примеры API

### Создать платёж

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: changeme-use-at-least-32-chars-in-prod" \
  -H "Idempotency-Key: test-001" \
  -d '{
    "amount": 1500.00,
    "currency": "RUB",
    "description": "Test payment",
    "webhook_url": "https://httpbin.org/post"
  }' | python -m json.tool
```

Ответ (HTTP 202):
```json
{
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "amount": "1500.00",
    "currency": "RUB",
    "description": "Test payment",
    "status": "pending",
    "idempotency_key": "test-001",
    "webhook_url": "https://httpbin.org/post",
    "created_at": "2026-05-27T12:00:00Z",
    "processed_at": null
}
```

### Получить платёж по ID

Подставьте `id` из ответа на создание:

```bash
curl -s http://localhost:8000/api/v1/payments/{payment_id} \
  -H "X-API-Key: changeme-use-at-least-32-chars-in-prod" | python -m json.tool
```

### Проверка идемпотентности

Повторный запрос с тем же `Idempotency-Key` вернёт тот же платёж, даже если тело запроса отличается:

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: changeme-use-at-least-32-chars-in-prod" \
  -H "Idempotency-Key: test-001" \
  -d '{
    "amount": 9999.99,
    "currency": "USD",
    "description": "Different data, same key"
  }' | python -m json.tool
```

> Ответ будет идентичен первому запросу -- тот же `id`, `amount`, `currency`.

### Создать платёж с метаданными

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: changeme-use-at-least-32-chars-in-prod" \
  -H "Idempotency-Key: test-002" \
  -d '{
    "amount": 299.99,
    "currency": "EUR",
    "description": "Order #42",
    "webhook_url": "https://httpbin.org/post",
    "metadata": {"order_id": 42, "user": "test"}
  }' | python -m json.tool
```

## Структура проекта

```
app/            -- общее: модели, схемы, настройки, подключение к БД
api/            -- FastAPI приложение (REST эндпоинты)
consumer/       -- FastStream consumer (outbox relay, обработка платежей, webhook)
alembic/        -- миграции базы данных
tests/          -- unit и integration тесты
docker-compose.yml
Dockerfile
.env.example
```

## Переменные окружения

| Переменная | Описание | По умолчанию |
|------------|----------|--------------|
| `DATABASE_URL` | Строка подключения PostgreSQL | `postgresql+asyncpg://postgres:postgres@postgres:5432/payments` |
| `RABBITMQ_URL` | Строка подключения RabbitMQ (AMQP) | `amqp://guest:guest@rabbitmq:5672/` |
| `API_KEY` | Статический API-ключ для аутентификации | `changeme-use-at-least-32-chars-in-prod` |
| `WEBHOOK_TIMEOUT` | Таймаут HTTP-запроса webhook (секунды) | `10.0` |

> Для локальной разработки без Docker замените `postgres` и `rabbitmq` на `localhost` в URL.

## Тестирование

```bash
# Запуск тестов (требуется запущенные postgres и rabbitmq)
docker compose up -d postgres rabbitmq
pytest tests/ -v
```
