# План-задание для Kimi Code

## 1. Цель

Реализовать распределённый сервер задач со следующими характеристиками:

- сервер принимает задачи через HTTP API;
- NATS JetStream используется для надёжной доставки;
- поддерживается до 2000 воркеров в отдельных LXC-контейнерах;
- каждый воркер имеет настраиваемую конкурентность;
- обработчики могут блокировать поток;
- долгие задачи продлевают аренду через `Progress`;
- реализуется best-effort отмена активных задач, аналогичная Asynq;
- воркеры можно создавать в отдельных Rust- и Go-проектах;
- статусы и результаты задач доступны через API;
- система переживает перезапуск воркеров, сервера и отдельных NATS-нод;
- повторная доставка не должна приводить к некорректному дублированию результатов.

Основной принцип:

> JetStream отвечает за доставку, PostgreSQL — за состояние и результаты, Core NATS — за heartbeat и best-effort отмену.

---

## 2. Принятые архитектурные решения

Не выносить эти решения на дополнительное согласование, использовать их как исходные требования:

| Компонент | Решение |
|---|---|
| HTTP-сервер | Rust, Axum |
| Rust-клиент NATS | `async-nats` |
| Go-клиент NATS | официальный `nats.go` |
| Формат сообщений | JSON |
| Описание контрактов | JSON Schema и OpenAPI |
| Идентификатор задачи | UUIDv7 в строковом представлении |
| Состояние задач | PostgreSQL |
| Надёжная публикация из БД | Transactional Outbox |
| Конкурентность Rust | `Semaphore` + `spawn_blocking` |
| Конкурентность Go | semaphore на основе buffered channel |
| Отмена Rust | `CancellationToken` |
| Отмена Go | `context.Context` |
| Heartbeat | Core NATS, каждые 5 секунд |
| Worker timeout | 15 секунд |
| Подтверждения | Explicit Ack |
| `AckWait` | 60 секунд |
| `Progress` | Каждые 20 секунд |
| Максимум попыток | 5 доставок, включая первоначальную |
| Отмена | Best-effort, только активные задачи |
| Поведение после отмены | Как failed attempt, с retry по общей политике |

---

## 3. Общая архитектура

```text
                         ┌────────────────────┐
                         │     PostgreSQL     │
                         │                    │
                         │ tasks              │
                         │ outbox             │
                         │ task_events        │
                         └─────────▲──────────┘
                                   │
Клиент                             │
   │                               │
   │ HTTP                          │
   ▼                               │
┌──────────────────────────────────────────────┐
│                   Server                     │
│                                              │
│ HTTP API                                     │
│ Outbox Publisher ───────────┐                │
│ Event Projector             │                │
│ Heartbeat Monitor           │                │
│ DLQ Manager                 │                │
└──────────────▲──────────────┼────────────────┘
               │              │
               │              │ Publish + PubAck
               │              ▼
               │      ┌─────────────────────────┐
               │      │     NATS JetStream      │
               │      │                         │
               │      │ Stream JOBS             │
               │      │ Stream TASK_EVENTS      │
               │      │ Stream JOBS_DLQ         │
               │      └───────────┬─────────────┘
               │                  │
               │                  │ Pull
               │                  ▼
               │      ┌─────────────────────────┐
               │      │ Workers                 │
               │      │                         │
               │      │ Rust LXC × N            │
               │      │ Go LXC × M              │
               │      │ N + M ≤ 2000            │
               │      └───────────┬─────────────┘
               │                  │
               └──────────────────┘
                    Task events

Core NATS:
Workers ──heartbeat──> Server
Server  ──cancel─────> Все workers
```

Сервер не выбирает конкретный воркер и не поддерживает с ним постоянное HTTP-соединение.

---

## 4. Структура репозитория

Создать monorepo:

```text
task-platform/
├── Cargo.toml
├── go.work
├── README.md
│
├── crates/
│   ├── contracts/
│   │   ├── Cargo.toml
│   │   ├── openapi.yaml
│   │   ├── task-envelope-v1.schema.json
│   │   ├── task-event-v1.schema.json
│   │   ├── task-result-v1.schema.json
│   │   ├── cancel-request-v1.schema.json
│   │   ├── worker-heartbeat-v1.schema.json
│   │   ├── worker-update-v1.schema.json
│   │   ├── examples/
│   │   │   ├── task.json
│   │   │   ├── event.json
│   │   │   └── heartbeat.json
│   │   ├── tasks/
│   │   │   ├── example-echo-v1.schema.json
│   │   │   └── example-blocking-v1.schema.json
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   └── protocol.rs
│   │   └── tests/
│   │       └── contracts.rs
│   │
│   ├── server/
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── main.rs
│   │       ├── config.rs
│   │       ├── api/
│   │       │   ├── mod.rs
│   │       │   ├── tasks.rs
│   │       │   └── workers.rs
│   │       ├── db/
│   │       │   ├── mod.rs
│   │       │   ├── tasks.rs
│   │       │   ├── outbox.rs
│   │       │   └── events.rs
│   │       ├── nats/
│   │       │   ├── mod.rs
│   │       │   ├── provision.rs
│   │       │   ├── publisher.rs
│   │       │   └── cancellation.rs
│   │       ├── services/
│   │       │   ├── outbox_publisher.rs
│   │       │   ├── event_projector.rs
│   │       │   ├── heartbeat_monitor.rs
│   │       │   └── dlq_manager.rs
│   │       ├── observability.rs
│   │       └── shutdown.rs
│   │
│   └── worker-sdk/
│       ├── Cargo.toml
│       └── src/
│           ├── lib.rs
│           ├── config.rs
│           ├── consumer.rs
│           ├── runner.rs
│           ├── handler.rs
│           ├── cancellation.rs
│           ├── heartbeat.rs
│           ├── events.rs
│           ├── errors.rs
│           └── shutdown.rs
│
├── go/
│   └── worker-sdk/
│       ├── go.mod
│       ├── config.go
│       ├── protocol.go
│       ├── worker.go
│       ├── consumer.go
│       ├── handler.go
│       ├── cancellation.go
│       ├── heartbeat.go
│       ├── events.go
│       └── errors.go
│
├── examples/
│   ├── rust-worker/
│   │   ├── Cargo.toml
│   │   └── src/main.rs
│   └── go-worker/
│       ├── go.mod
│       └── main.go
│
├── migrations/
│   ├── 0001_create_tasks.sql
│   ├── 0002_create_outbox.sql
│   └── 0003_create_task_events.sql
│
├── deploy/
│   ├── docker-compose.yaml
│   ├── nats/
│   ├── lxc/
│   └── systemd/
│
└── tests/
    ├── integration/
    ├── interoperability/
    ├── reliability/
    └── load/
```

Должно получиться два основных типа исполняемых файлов:

- `server`;
- пользовательский worker, собранный на Rust или Go SDK.

Provision реализовать как команду сервера:

```bash
server provision
server run
```

---

## 5. Контракты

### 5.1. Задача

Subject:

```text
jobs.submit.<queue>
```

JSON:

```json
{
  "schema_version": 1,
  "id": "019c3f4e-8a42-7c20-a812-6a4d6e4e52b4",
  "queue": "default",
  "kind": "example.blocking",
  "created_at": "2026-12-19T12:00:00Z",
  "trace_id": "4f2f82c9f07b46d2a8ecbd3e5318d6df",
  "payload": {
    "duration_ms": 5000
  }
}
```

Правила:

- `queue` — один NATS subject token без точек и пробелов;
- `kind` определяет обработчик;
- `payload` валидируется относительно схемы конкретного `kind`;
- неизвестные поля envelope игнорируются для обратной совместимости;
- сервер формирует `id`, `created_at` и `trace_id`;
- воркер не изменяет исходную задачу.

NATS headers:

```text
Content-Type: application/json
Nats-Msg-Id: <task.id>
Task-Schema-Version: 1
```

### 5.2. Событие выполнения

Subject:

```text
tasks.events.<task_id>
```

Типы событий:

```text
task.started
task.progress
task.retrying
task.succeeded
task.failed
task.cancel_signal_received
```

Envelope:

```json
{
  "schema_version": 1,
  "event_id": "019c3f50-8d5d-7f31-98dc-cd4606b344c8",
  "task_id": "019c3f4e-8a42-7c20-a812-6a4d6e4e52b4",
  "event_type": "task.succeeded",
  "worker_id": "rust-worker-001",
  "instance_id": "019c3f4e-90a1-7a34-8f4d-bfefc86b6bd1",
  "attempt": 1,
  "occurred_at": "2026-12-19T12:00:05Z",
  "payload": {
    "result": {
      "status": "ok"
    }
  }
}
```

Для публикации события использовать:

```text
Nats-Msg-Id: <event_id>
```

### 5.3. Heartbeat

Subject:

```text
workers.heartbeat.<worker_id>
```

```json
{
  "schema_version": 1,
  "worker_id": "rust-worker-001",
  "instance_id": "019c3f4e-90a1-7a34-8f4d-bfefc86b6bd1",
  "language": "rust",
  "queue": "default",
  "capacity": 4,
  "in_flight": 2,
  "started_at": "2026-12-19T11:59:00Z",
  "timestamp": "2026-12-19T12:00:05Z"
}
```

### 5.4. Отмена

Subject:

```text
tasks.cancel
```

```json
{
  "schema_version": 1,
  "task_id": "019c3f4e-8a42-7c20-a812-6a4d6e4e52b4",
  "requested_at": "2026-12-19T12:00:03Z"
}
```

Команда не сохраняется в JetStream.

---

## 6. Ресурсы NATS

Реализовать `server provision`.

### Stream `JOBS`

```text
subjects:         jobs.submit.>
retention:        WorkQueue
storage:          File
discard:          New
replicas:         3 в production, 1 локально
duplicate_window: 2 минуты
max_bytes:        конфигурируемый
```

При переполнении новые задачи должны отклоняться, а старые не должны молча удаляться.

### Consumer для каждой очереди

Для очереди `default`:

```text
stream:            JOBS
durable:           WORKERS_DEFAULT
type:              Pull
filter_subject:    jobs.submit.default
ack_policy:        Explicit
ack_wait:          60 секунд
max_deliver:       5
```

Лимиты рассчитывать от общей конкурентности:

```text
total_capacity = Σ concurrency всех воркеров очереди

max_ack_pending ≥ total_capacity × 1.5
max_waiting     ≥ ожидаемое количество pull-запросов × 1.5
```

Например, при 2000 воркерах с `concurrency = 1`:

```text
max_ack_pending = 3000–5000
max_waiting     = 3000–5000
```

При `concurrency = 4` эти значения нужно пересчитать.

### Stream `TASK_EVENTS`

```text
subjects:  tasks.events.>
retention: Limits
storage:   File
replicas:  3 в production
max_age:   7 дней
```

Consumer:

```text
SERVER_EVENT_PROJECTOR
```

Несколько экземпляров сервера могут совместно использовать этот Consumer.

### Stream `JOBS_DLQ`

```text
subjects:  jobs.dlq.>
retention: Limits
storage:   File
replicas:  3 в production
max_age:   30 дней
```

---

## 7. PostgreSQL

### Таблица `tasks`

```sql
CREATE TABLE tasks (
    id               UUID PRIMARY KEY,
    idempotency_key  TEXT UNIQUE,
    queue            TEXT NOT NULL,
    kind             TEXT NOT NULL,
    schema_version   INTEGER NOT NULL,
    payload          JSONB NOT NULL,
    status           TEXT NOT NULL,
    attempts         INTEGER NOT NULL DEFAULT 0,
    worker_id        TEXT,
    result           JSONB,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

Статусы:

```text
pending
running
retry
succeeded
failed
archived
```

Для Asynq-совместимой отмены терминальный статус `cancelled` не требуется: отмена рассматривается как failed attempt и может привести к retry.

Допустимые переходы статусов:

```text
pending   → running
running   → succeeded | retry | failed
retry     → running
succeeded → archived
failed    → archived
```

Терминальные статусы `succeeded`, `failed`, `archived` не перезаписываются запоздалыми событиями предыдущих попыток. Event Projector применяет событие только при допустимом переходе; иначе событие сохраняется в `task_events`, но статус задачи не меняется.

### Таблица `outbox`

```sql
CREATE TABLE outbox (
    id               UUID PRIMARY KEY,
    task_id          UUID NOT NULL REFERENCES tasks(id),
    subject          TEXT NOT NULL,
    payload          BYTEA NOT NULL,
    headers          JSONB NOT NULL,
    publish_attempts INTEGER NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at     TIMESTAMPTZ,
    last_error       TEXT
);
```

### Таблица `task_events`

```sql
CREATE TABLE task_events (
    event_id    UUID PRIMARY KEY,
    task_id     UUID NOT NULL,
    event_type  TEXT NOT NULL,
    worker_id   TEXT,
    attempt     INTEGER,
    payload     JSONB NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

`event_id` обеспечивает идемпотентность Event Projector.

---

## 8. HTTP API

Реализовать и описать в OpenAPI.

Аутентификация: опциональный статический bearer-токен `SERVER_API_TOKEN`. Если переменная не задана, API работает без аутентификации — это допустимо только для локальной разработки.

### Создание задачи

```http
POST /v1/tasks
Idempotency-Key: optional-client-key
Content-Type: application/json
```

```json
{
  "queue": "default",
  "kind": "example.blocking",
  "payload": {
    "duration_ms": 5000
  }
}
```

Алгоритм:

1. Провалидировать запрос.
2. Создать UUIDv7.
3. В одной транзакции создать `tasks` и `outbox`.
4. Вернуть `202 Accepted`.

```json
{
  "task_id": "019c3f4e-8a42-7c20-a812-6a4d6e4e52b4",
  "status": "pending"
}
```

Повторный запрос с тем же `Idempotency-Key` должен вернуть существующую задачу.

### Получение задачи

```http
GET /v1/tasks/{task_id}
```

Возвращать статус, попытки, результат и последнюю ошибку.

### Отмена активной задачи

```http
POST /v1/tasks/{task_id}/cancel
```

Алгоритм:

1. Если задача терминально завершена — `409 Conflict`.
2. Опубликовать команду в `tasks.cancel`.
3. Вернуть `202 Accepted`.

`202` означает только отправку сигнала, а не подтверждённую остановку.

Отмена pending-задачи в этой версии не реализуется.

### Воркеры

```http
GET /v1/workers
GET /v1/workers/{worker_id}
```

Состояние:

- `online`, если heartbeat был не более 15 секунд назад;
- `offline` иначе.

### Служебные endpoint

```text
GET /health/live
GET /health/ready
GET /metrics
```

Readiness должна проверять доступность PostgreSQL и NATS.

---

## 9. Фоновые компоненты сервера

### 9.1. Outbox Publisher

1. Читать неопубликованные записи.
2. При нескольких репликах использовать `FOR UPDATE SKIP LOCKED`.
3. Публиковать задачи в `jobs.submit.<queue>`.
4. Дожидаться JetStream `PubAck`.
5. Отмечать запись опубликованной.
6. При ошибке повторять с экспоненциальной задержкой и jitter.

После `PubAck`, но до обновления БД возможна повторная публикация. Это допустимо: использовать одинаковый `Nats-Msg-Id`, а обработчики должны быть идемпотентными.

### 9.2. Event Projector

1. Получать события из `TASK_EVENTS`.
2. Проверять уникальность `event_id`.
3. В транзакции обновлять `tasks` и сохранять событие.
4. После commit отправлять `Ack`.
5. При временной ошибке БД — `Nak`.
6. При невалидном событии — сохранить ошибку и `Term`.
7. Параметры Consumer `SERVER_EVENT_PROJECTOR`: `ack_wait` 30 секунд, `max_deliver` не ограничен; при повторных сбоях PostgreSQL применять backoff на стороне projector, чтобы `Nak` не блокировал обработку надолго.

### 9.3. Heartbeat Monitor

Каждый экземпляр сервера подписывается на:

```text
workers.heartbeat.*
```

Это обычная подписка, не queue group: каждый сервер получает все heartbeat и поддерживает собственную eventually-consistent карту воркеров.

Историю heartbeat не сохранять в PostgreSQL.

### 9.4. DLQ Manager

Исчерпание `max_deliver` отслеживать через JetStream advisory:

```text
$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.JOBS.<consumer>
```

Обрабатывать:

- постоянные ошибки;
- исчерпание `max_deliver`;
- невалидные задачи;
- сообщения без зарегистрированного обработчика.

Перед `Term` сообщение должно быть успешно сохранено в DLQ.

---

## 10. Rust Worker SDK

### Публичный API

```rust
Worker::new(WorkerConfig {
    nats_url,
    stream: "JOBS".into(),
    consumer: "WORKERS_DEFAULT".into(),
    queue: "default".into(),
    worker_id,
    concurrency,
})
.handler("example.blocking", handler)
.run()
.await?;
```

### Обработчик

```rust
pub trait TaskHandler: Send + Sync + 'static {
    fn execute(
        &self,
        ctx: TaskContext,
        task: Task,
    ) -> Result<serde_json::Value, TaskError>;
}
```

`TaskContext` содержит:

- `CancellationToken`;
- `task_id`;
- `attempt`;
- `trace_id`;
- метод `is_cancelled()`.

### Ошибки

```rust
pub enum TaskError {
    Cancelled,
    Temporary(String),
    Permanent(String),
}
```

Дополнительно обрабатывать panic через `JoinError`.

### Runtime

Для Rust-воркера:

- 1–2 async worker thread;
- `max_blocking_threads = concurrency`, плюс небольшой резерв при необходимости;
- блокирующие обработчики запускать только через `spawn_blocking`.

### Pull-цикл

1. Захватить `Semaphore` до получения новой задачи.
2. Для долгих blocking-задач использовать batch 1.
3. Зарегистрировать задачу в локальном cancellation registry.
4. Создать `CancellationToken`.
5. Запустить `spawn_blocking`.
6. Параллельно отправлять `Progress` каждые 20 секунд.
7. Дождаться выхода обработчика.
8. Удалить регистрацию.
9. Опубликовать результат/событие и дождаться `PubAck`.
10. Выполнить финальный JetStream-ответ.

Маппинг:

| Результат | Действие |
|---|---|
| `Ok(result)` | `task.succeeded` → `Ack` |
| `Temporary` | `task.retrying` → `Nak(delay)` |
| `Permanent` | DLQ + `task.failed` → `Term` |
| `Cancelled` | Как `Temporary`, согласно Asynq semantics |
| Panic | Как `Temporary` |

При получении отмены не отправлять `Nak` немедленно: дождаться завершения blocking-потока, продолжая отправлять `Progress`.

---

## 11. Go Worker SDK

Публичный API должен быть аналогичен Rust:

```go
worker, err := taskworker.New(taskworker.Config{
    NATSURL:     natsURL,
    Stream:      "JOBS",
    Consumer:    "WORKERS_DEFAULT",
    Queue:       "default",
    WorkerID:    workerID,
    Concurrency: concurrency,
})
```

Регистрация:

```go
worker.Handle("example.blocking", func(
    ctx context.Context,
    task taskworker.Task,
) (any, error) {
    for {
        select {
        case <-ctx.Done():
            return nil, taskworker.Cancelled()
        default:
        }

        // Следующий этап работы.
    }
})
```

Ошибки:

```go
taskworker.Temporary(err)
taskworker.Permanent(err)
taskworker.Cancelled()
```

Требования:

- семафор захватывается до получения задачи;
- каждая задача получает `context.WithCancel`;
- обработчики вызывают `ctx.Done()`;
- panic перехватывается через `recover`;
- heartbeat и `Progress` не зависят от блокирующего обработчика;
- завершение через `context.Context` и `os.Signal`;
- публичное поведение `Ack/Nak/Term/Progress` полностью совпадает с Rust SDK.

---

## 12. Отмена задач

Реализовать отдельно от основной очереди.

Каждый воркер:

1. Подписывается на `tasks.cancel`.
2. Получает `task_id`.
3. Ищет его только в локальном реестре.
4. Вызывает отмену соответствующего token/context.
5. Публикует событие `task.cancel_signal_received`.

Если задача выполняется на другом воркере, команда игнорируется.

Если воркер был отключён от NATS, команда теряется — это ожидаемое best-effort поведение.

В реестре предусмотреть `execution_id`, чтобы одинаковый `task_id`, случайно выполняемый более чем в одном локальном execution, не перезаписывал регистрацию другого execution.

Отмена:

- не удаляет задачу из Stream;
- не делает `Ack` автоматически;
- не останавливает произвольный блокирующий вызов;
- не откатывает внешние side effects;
- не гарантирует терминальный статус `cancelled`;
- после выхода обработчика идёт по обычной retry-политике.

---

## 13. Heartbeat и shutdown

### Heartbeat

Каждый воркер отправляет heartbeat:

- сразу после запуска;
- затем каждые 5 секунд;
- с небольшим jitter, чтобы 2000 контейнеров не отправляли одновременные всплески.

Показывать:

- `capacity`;
- `in_flight`;
- `worker_id`;
- `instance_id`;
- язык SDK;
- очередь;
- время запуска.

### Graceful shutdown

По `SIGTERM` или `SIGINT`:

1. Прекратить pull новых задач.
2. Продолжать heartbeat.
3. Продолжать `Progress`.
4. Дождаться текущих задач до настроенного timeout.
5. Завершить и подтвердить успешные задачи.
6. Для задач, которые можно безопасно прервать, инициировать cooperative cancellation.
7. Не считать удаление `JoinHandle` остановкой blocking-потока.
8. После завершения отправить последний heartbeat со статусом `stopping`, если это предусмотрено контрактом.

Принудительное убийство процессов задач в первую версию не включать.

---

## 14. Конфигурация

### Сервер

```text
SERVER_HTTP_ADDR=0.0.0.0:8080
SERVER_API_TOKEN=change-me
NATS_URL=nats://nats-1:4222,nats://nats-2:4222,nats://nats-3:4222
DATABASE_URL=postgres://...
NATS_REPLICAS=3
NATS_JOBS_MAX_BYTES=-1
PROVISION_QUEUES=default:2000
SHUTDOWN_TIMEOUT=30s
LOG_FORMAT=json
```

### Воркер

```text
NATS_URL=nats://nats-1:4222,nats://nats-2:4222,nats://nats-3:4222
WORKER_ID=worker-lxc-001
WORKER_QUEUE=default
WORKER_STREAM=JOBS
WORKER_CONSUMER=WORKERS_DEFAULT
WORKER_CONCURRENCY=1
WORKER_ACK_WAIT=60s
WORKER_HEARTBEAT_INTERVAL=5s
WORKER_SHUTDOWN_TIMEOUT=30s
LOG_FORMAT=json
```

Валидация при старте:

- `WORKER_CONCURRENCY >= 1`;
- `worker_id` непустой;
- queue безопасен для NATS subject;
- Stream и Consumer существуют;
- обработчиков для очереди больше нуля;
- конфигурация Rust и Go интерпретируется одинаково.

---

## 15. Наблюдаемость и безопасность

### Метрики

```text
tasks_received_total
tasks_published_total
tasks_succeeded_total
tasks_failed_total
tasks_retried_total
task_duration_seconds
worker_in_flight
worker_concurrency
worker_heartbeat_total
cancel_signals_sent_total
cancel_signals_received_total
nats_reconnects_total
jetstream_redeliveries_total
outbox_pending
event_projector_lag
```

### Логи

Структурированные JSON-поля:

```text
task_id
event_id
queue
kind
worker_id
instance_id
attempt
trace_id
duration_ms
error_type
```

Не записывать чувствительный payload в логи по умолчанию.

### NATS permissions

Сервер:

- publish в `jobs.submit.>`;
- publish в `tasks.cancel`;
- subscribe на `workers.heartbeat.*`;
- consume из `TASK_EVENTS`;
- доступ к DLQ-администрированию.

Воркер:

- pull только из назначенного Consumer;
- publish в `tasks.events.>`;
- publish heartbeat;
- subscribe на `tasks.cancel`;
- без прав создания и изменения Stream/Consumer.

Provision выполняется отдельными административными учётными данными.

---

## 16. Тестирование

### Контрактные тесты

- JSON Schema валидирует примеры;
- Rust сериализация совместима с Go;
- Go сериализация совместима с Rust;
- golden JSON files одинаково читаются обоими SDK;
- неизвестные необязательные поля не ломают старые версии.

### Интеграционные тесты

Поднять PostgreSQL и NATS в Docker Compose.

Проверить:

1. Создание задачи через API.
2. Outbox публикует задачу.
3. Rust-воркер выполняет задачу.
4. Go-воркер выполняет задачу.
5. Результат появляется в PostgreSQL.
6. API возвращает результат.
7. Временная ошибка вызывает retry.
8. Постоянная ошибка попадает в DLQ.
9. После пятой доставки задача попадает в архив/DLQ.
10. `Progress` предотвращает redelivery долгой задачи.
11. Блокирующий обработчик не останавливает heartbeat.
12. Конкурентность никогда не превышает настройку.
13. Отмена активной Go-задачи отменяет `context.Context`.
14. Отмена активной Rust-задачи отменяет `CancellationToken`.
15. Отмена задачи на другом воркере игнорируется локально.
16. Graceful shutdown прекращает получение новых задач.
17. Повторная обработка события не дублирует запись в БД.
18. Повторный `Idempotency-Key` не создаёт вторую задачу.

### Reliability-тесты

Обязательные сценарии:

- убить воркер после получения задачи, но до `Ack`;
- убить воркер после выполнения side effect, но до `Ack`;
- убить воркер после публикации результата, но до `Ack`;
- перезапустить сервер с непустым outbox;
- перезапустить NATS-ноду;
- временно разорвать соединение воркера с NATS;
- одновременно завершить 10% воркеров;
- отменить задачу одновременно с её успешным завершением.

Критерий — отсутствие потерянных принятых задач. Повторная доставка допускается.

### Нагрузочные тесты

На staging:

- 2000 реальных LXC-контейнеров;
- `concurrency = 1`, затем отдельный тест с большим `C`;
- 2000 NATS-подключений;
- около 400 heartbeat/с при интервале 5 секунд;
- массовый запуск и reconnect с jitter;
- очередь из большого backlog;
- `max_ack_pending` и `max_waiting` не ограничивают запланированную ёмкость;
- heartbeat остаётся своевременным при полностью занятых blocking-пулах.

---

## 17. Порядок выполнения для Kimi Code

Выполнять последовательно, не переходя к следующему этапу без работающих проверок предыдущего.

### Этап 1. Каркас

- Создать workspace и структуру каталогов.
- Добавить Docker Compose: NATS, PostgreSQL, server, example workers.
- Настроить форматирование, линтеры и тесты.
- Добавить конфигурацию и structured logging.

Проверка:

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --workspace
go test ./...
```

### Этап 2. Контракты

- Написать JSON Schema и OpenAPI.
- Добавить Rust- и Go-структуры.
- Добавить cross-language golden tests.

### Этап 3. Provision и PostgreSQL

- Реализовать миграции.
- Реализовать `server provision`.
- Создать все Stream, Consumer и DLQ.
- Добавить локальные и production-параметры репликации.

### Этап 4. Сервер

- Реализовать HTTP API.
- Реализовать Outbox Publisher.
- Реализовать Event Projector.
- Реализовать heartbeat monitor.
- Добавить health endpoints и метрики.

### Этап 5. Rust SDK

- Pull consumer.
- Semaphore.
- Blocking runner.
- `Ack/Nak/Term/Progress`.
- Cancellation registry.
- Heartbeat.
- Graceful shutdown.
- Пример `rust-worker`.

### Этап 6. Go SDK

- Повторить поведение Rust SDK.
- Использовать `context.Context`.
- Добавить semaphore, cancellation, heartbeat и shutdown.
- Добавить пример `go-worker`.

### Этап 7. Надёжность

- Retry с задержкой.
- DLQ.
- Обработка panic.
- Идемпотентность API и Event Projector.
- Reconnect и backoff.
- Все reliability-тесты.

### Этап 8. Эксплуатация

- Systemd unit для LXC.
- Примеры переменных окружения.
- Настройка NATS TLS и permissions.
- Runbook по добавлению очереди, воркера и нового `kind`.
- Нагрузочные сценарии и dashboard.

После каждого этапа Kimi Code должен:

1. Запустить соответствующие тесты.
2. Исправить ошибки.
3. Показать краткий список изменённых компонентов.
4. Не оставлять `TODO`, заглушки или неработающие публичные методы в завершённом этапе.
5. Не менять контракт без обновления JSON Schema и тестов совместимости.

---

## 18. Definition of Done

Система считается завершённой, когда:

- сервер принимает задачу и возвращает `202`;
- принятая задача не теряется при перезапуске сервера;
- Rust- и Go-воркеры обрабатывают одну очередь;
- воркеры не требуют изменения сервера при добавлении нового проекта;
- конкурентность настраивается отдельно для каждого LXC;
- блокирующая задача не мешает NATS, heartbeat и отмене;
- долгая задача не перераспределяется, пока отправляется `Progress`;
- падение воркера приводит к повторной доставке;
- отмена соответствует best-effort модели Asynq;
- результат доступен через HTTP API;
- постоянно невыполняемые задачи попадают в DLQ;
- повторные события не портят состояние PostgreSQL;
- все integration, interoperability и reliability-тесты проходят;
- staging-тест подтверждает работу с 2000 LXC-воркерами;
- документация содержит пример создания нового воркера на Rust и Go.